from necroflow.rules import Constraints, Inputs, Outputs, Command
import hashlib
import time
from pathlib import Path

import pytest
import tomlkit

from necroflow import Pipeline, DAG, Node
from necroflow.executor import run
from necroflow.planning import Verdict, plan_execution


class A(Node):
    filename = "a"


class B(Node):
    filename = "b"


class C(Node):
    filename = "c"


R_make_a = Command._create("make_a", Inputs(x=str), Outputs(a=A), "touch {a}")
R_make_b = Command._create("make_b", Inputs(a=A), Outputs(b=B), "touch {b}")
R_fail_c = Command._create(
    "fail_c", Inputs(x=str), Outputs(c=C), "{{ : {c}; exit 1; }}"
)
R_signal_c = Command._create(
    "signal_c", Inputs(x=str), Outputs(c=C), "{{ : {c}; kill -TERM $$; }}"
)


def _call(tmp_path):
    pipeline = Pipeline(DAG(tmp_path))
    node = R_make_a(pipeline, x="x")
    return node.rule_call


def simple_dag(tmp_path):
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.a = R_make_a(P, x="x")
    P.b = R_make_b(P, P.a)
    dag.require([P.b])
    return dag, P


# --- the commit record: `.rip/dependencies.toml` ---


def test_fresh_call_is_not_committed(tmp_path):
    assert not _call(tmp_path).is_committed


def test_successful_run_commits_every_call(tmp_path):
    dag, P = simple_dag(tmp_path)
    dag.run()

    for call in dag.calls.values():
        assert call.is_committed


def test_discard_commit_removes_the_record(tmp_path):
    dag, P = simple_dag(tmp_path)
    dag.run()

    P.b.rule_call.discard_commit()

    assert not P.b.rule_call.is_committed
    assert P.b.rule_call.read_dependencies() is None


# --- integration: a crash mid-attempt → the call reruns ---


def test_crash_mid_attempt_reruns_call(tmp_path):
    """An attempt discards the record first, so a crash leaves it uncommitted."""
    dag, P = simple_dag(tmp_path)
    dag.run()
    P.b.rule_call.discard_commit()  # what a started attempt does first
    P.b.path.write_text("half written")

    key = P.b.rule_call.relative_path
    plan = plan_execution(dag)
    assert plan.verdicts[key] is Verdict.STALE
    assert plan.reasons[key] == ({"kind": "incomplete_run"},)

    dag.run()
    assert P.b.path.read_text() == ""


def test_failed_forced_rerun_is_not_trusted(tmp_path):
    """The old record matches a forced rerun's recipe and parents.

    It must not survive the rerun, or a failure would leave partial outputs
    looking up to date.
    """
    flag = tmp_path / "fail-now"
    rule = Command._create(
        "flaky",
        Inputs(flag=str),
        Outputs(c=C),
        "printf partial > {c}; test ! -e {flag}",
    )
    dag = DAG(outdir=tmp_path / "nodes")
    P = Pipeline(dag)
    P.c = rule(P, flag=str(flag))
    dag.require([P.c])
    run(dag)
    assert P.c.rule_call.is_committed

    flag.touch()
    with pytest.raises(Exception):
        run(dag, forced_stale_call_keys={P.c.rule_call.relative_path})

    assert P.c.path.read_text() == "partial"
    assert not P.c.rule_call.is_committed
    flag.unlink()
    plan = plan_execution(dag)
    assert plan.reasons[P.c.rule_call.relative_path] == ({"kind": "incomplete_run"},)


# --- integration: failed or interrupted attempts leave no record ---


def test_failed_node_is_not_committed(tmp_path):
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.c = R_fail_c(P, x="x")
    dag.require([P.c])

    with pytest.raises(Exception):
        dag.run()

    assert not P.c.rule_call.is_committed


def test_interrupted_node_is_not_committed(tmp_path):
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.c = R_signal_c(P, x="x")
    dag.require([P.c])

    with pytest.raises(Exception):
        dag.run()

    assert not P.c.rule_call.is_committed


# --- integration: retry after failure / interruption ---


class X(Node):
    filename = "x"


class Y(Node):
    filename = "y"


R2_make_x = Command._create("make_x", Inputs(v=str), Outputs(x=X), "touch {x}")
R2_make_y_fail = Command._create(
    "make_y_fail", Inputs(x=X), Outputs(y=Y), "touch {y} && exit 1"
)
R2_make_y_signal = Command._create(
    "make_y_signal", Inputs(x=X), Outputs(y=Y), "touch {y}; kill -TERM $$"
)


def _xy_dag(tmp_path, y_rule="make_y_fail"):
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    rules = {
        "make_y_fail": R2_make_y_fail,
        "make_y_signal": R2_make_y_signal,
    }
    P.x = R2_make_x(P, v="v")
    P.y = rules[y_rule](P, P.x)
    P.finish()
    dag.require(P.sinks())
    return dag, P


def test_failed_node_reruns_on_retry(tmp_path):
    dag, P = _xy_dag(tmp_path, "make_y_fail")

    with pytest.raises(Exception):
        dag.run()

    x = next(n for n in dag.nodes if n.rule.__name__ == "make_x")
    y = next(n for n in dag.nodes if n.rule.__name__ == "make_y_fail")
    assert x.path.exists() and y.path.exists()

    x_mtime = x.path.stat().st_mtime
    y_mtime = y.path.stat().st_mtime
    time.sleep(0.05)

    with pytest.raises(Exception):
        dag.run()

    assert x.path.stat().st_mtime == x_mtime
    assert y.path.stat().st_mtime > y_mtime


def test_interrupted_node_reruns_on_retry(tmp_path):
    dag, P = _xy_dag(tmp_path, "make_y_signal")

    with pytest.raises(Exception):
        dag.run()

    x = next(n for n in dag.nodes if n.rule.__name__ == "make_x")
    y = next(n for n in dag.nodes if n.rule.__name__ == "make_y_signal")
    assert x.path.exists() and y.path.exists()

    x_mtime = x.path.stat().st_mtime
    y_mtime = y.path.stat().st_mtime
    time.sleep(0.05)

    with pytest.raises(Exception):
        dag.run()

    assert x.path.stat().st_mtime == x_mtime
    assert y.path.stat().st_mtime > y_mtime


def test_directory_output_content_change_invalidates_children(tmp_path):
    """Directory outputs must hash relative file names and bytes for child staleness."""

    class Directory(Node):
        filename = "dataset"

    class Copied(Node):
        filename = "copied.txt"

    make_directory = Command._create(
        "make_directory",
        Inputs(value=str),
        Outputs(directory=Directory),
        "mkdir -p {directory}; printf original > {directory}/item.txt",
    )
    copy_item = Command._create(
        "copy_item",
        Inputs(directory=Directory),
        Outputs(copied=Copied),
        "cat {directory}/item.txt > {copied}",
    )

    def build():
        dag = DAG(tmp_path)
        pipeline = Pipeline(dag)
        pipeline.directory = make_directory(pipeline, value="stable")
        pipeline.copied = copy_item(pipeline, pipeline.directory)
        pipeline.finish()
        dag.require(pipeline.sinks())
        return dag, pipeline

    first_dag, first = build()
    first_dag.run()
    time.sleep(0.05)
    (first.directory.path / "item.txt").write_text("changed")

    second_dag, second = build()
    second_dag.run()

    assert second.copied.path.read_text() == "changed"


# --- integration: Node invalidators ---


def _sha256_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_nodetype_invalidator_external_file_change_reruns_call(tmp_path):
    dependency = tmp_path / "tool.bin"
    dependency.write_text("v1")

    def external_hash(node):
        return _sha256_file(Path(node.config["dependency"]))

    class ExternalInvalidated(Node):
        filename = "external.txt"
        invalidator = external_hash

    r_make_external = Command._create(
        "make_external",
        Inputs(text=str, dependency=str),
        Outputs(out=ExternalInvalidated),
        "echo {text} > {out}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.out = r_make_external(P, text="payload", dependency=str(dependency))

    P.finish()
    dag.require(P.sinks())
    dag.run()
    mtime_before = P.out.path.stat().st_mtime

    time.sleep(0.05)
    dependency.write_text("v2")
    dag.run()

    assert P.out.path.stat().st_mtime > mtime_before


def test_nodetype_invalidator_output_file_change_reruns_call(tmp_path):
    def output_hash(node):
        return _sha256_file(node.path)

    class OutputHashInvalidated(Node):
        filename = "output-hash.txt"
        invalidator = output_hash

    r_make_output_hash = Command._create(
        "make_output_hash",
        Inputs(text=str),
        Outputs(out=OutputHashInvalidated),
        "echo {text} > {out}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.out = r_make_output_hash(P, text="payload")
    P.finish()
    dag.require(P.sinks())
    dag.run()

    P.out.path.write_text("manual edit\n")
    assert P.out.path.read_text().strip() == "manual edit"

    dag.run()

    assert P.out.path.read_text().strip() == "payload"


def test_nodetype_invalidator_missing_metadata_reruns_call(tmp_path):
    def output_hash(node):
        return _sha256_file(node.path)

    class OutputInvalidated(Node):
        filename = "output.txt"
        invalidator = output_hash

    r_make_output = Command._create(
        "make_output",
        Inputs(text=str),
        Outputs(out=OutputInvalidated),
        "echo {text} > {out}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.out = r_make_output(P, text="payload")
    P.finish()
    dag.require(P.sinks())
    dag.run()
    dependencies = P.out.rule_call.dependencies_file
    record = tomlkit.parse(dependencies.read_text())
    assert record["invalidators"] == {"out": _sha256_file(P.out.path)}
    del record["invalidators"]
    dependencies.write_text(tomlkit.dumps(record))
    mtime_before = P.out.path.stat().st_mtime

    time.sleep(0.05)
    dag.run()

    assert P.out.path.stat().st_mtime > mtime_before


def test_invalidator_switched_off_and_on_does_not_trust_an_old_token(tmp_path):
    """A run without the invalidator forgets its token instead of keeping it.

    Built with tool A (token A), rebuilt without the invalidator on tool B,
    then checked again on tool A: the output came from B, so it must rerun.
    """
    tool = {"build": "A"}
    count = tmp_path / "count.txt"
    count.write_text("0")

    class Toggled(Node):
        filename = "toggled.txt"
        invalidator = staticmethod(lambda node: tool["build"])

    rule = Command._create(
        "make_toggled",
        Inputs(count=str),
        Outputs(out=Toggled),
        "n=$(cat {count}); echo $((n + 1)) > {count}; echo built > {out}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.out = rule(P, count=str(count))
    P.finish()
    dag.require(P.sinks())
    key = P.out.rule_call.relative_path

    run(dag)
    checker = Toggled.invalidator
    Toggled.invalidator = None
    tool["build"] = "B"
    run(dag, forced_stale_call_keys={key})
    Toggled.invalidator = checker
    tool["build"] = "A"
    run(dag)

    assert count.read_text().strip() == "3"


def test_nodetype_invalidator_must_return_string_token(tmp_path):
    """Invalidator tokens must be stable text suitable for plain metadata files."""

    class InvalidToken(Node):
        filename = "result"
        invalidator = lambda node: 42

    rule = Command._create(
        "invalid_token",
        Inputs(value=str),
        Outputs(result=InvalidToken),
        "touch {result}",
    )
    dag = DAG(tmp_path)
    pipeline = Pipeline(dag)
    pipeline.result = rule(pipeline, value="x")
    pipeline.finish()
    dag.require(pipeline.sinks())

    with pytest.raises(TypeError, match="invalidator for InvalidToken must return str"):
        dag.run()


def test_nodetype_invalidator_exception_fails_fast(tmp_path):
    should_raise = {"value": False}

    def maybe_raise(node):
        if should_raise["value"]:
            raise RuntimeError("invalidator failed")
        return "ok"

    class RaisingInvalidator(Node):
        filename = "raising.txt"
        invalidator = maybe_raise

    r_make_raising = Command._create(
        "make_raising",
        Inputs(text=str),
        Outputs(out=RaisingInvalidator),
        "echo {text} > {out}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.out = r_make_raising(P, text="payload")
    P.finish()
    dag.require(P.sinks())
    dag.run()

    should_raise["value"] = True
    with pytest.raises(RuntimeError, match="invalidator failed"):
        dag.run()


def test_multi_output_invalidator_reruns_shared_command_once(tmp_path):
    dependency = tmp_path / "dep.txt"
    dependency.write_text("v1")
    count = tmp_path / "count.txt"
    count.write_text("0")

    def external_hash(node):
        return _sha256_file(Path(node.config["dependency"]))

    class InvalidatedA(Node):
        filename = "a.txt"
        invalidator = external_hash

    class PlainB(Node):
        filename = "b.txt"

    r_make_pair = Command._create(
        "make_pair",
        Inputs(dependency=str, count=str),
        Outputs(a=InvalidatedA, b=PlainB),
        "n=$(cat {count}); n=$((n + 1)); echo $n > {count}; echo a > {a}; echo b > {b}",
    )
    dag = DAG(outdir=tmp_path)
    P = Pipeline(dag)
    P.a, P.b = r_make_pair(P, dependency=str(dependency), count=str(count))
    P.finish()
    dag.require(P.sinks())

    dag.run()
    assert count.read_text().strip() == "1"

    dependency.write_text("v2")
    dag.run()

    assert count.read_text().strip() == "2"
    assert P.a.path.exists()
    assert P.b.path.exists()
