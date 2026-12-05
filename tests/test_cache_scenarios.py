"""Every row of the cache-decision table, on one two-call pipeline.

    make_text(word) -> text.txt     call A
    upper(text)     -> upper.txt    call B, consumes A

Each test starts from a completed first run, changes one thing, runs again
and checks which call ran and which stayed cached. The rules are written as
modules in `tmp_path`, so code edits are real source edits.
"""

import os
import shutil
import time

import pytest

from necroflow import DAG, Node, Pipeline, hashers
from necroflow.config import load_module
from necroflow.executor import run
from necroflow.hashers import load_hasher
from necroflow.planning import Verdict, plan_execution


class Text(Node):
    filename = "text.txt"


class Upper(Node):
    filename = "upper.txt"


A_TEMPLATE = "echo {word} > {text}"
B_TEMPLATE = "tr a-z A-Z < {text} > {up}"
HEADER = "import necroflow as nf\nfrom test_cache_scenarios import Text, Upper\n\n"


class Reads:
    """BLAKE3 under its own name, recording which files it reads in full."""

    name = "blake3"

    def __init__(self):
        self.files: list[str] = []
        self._blake3 = load_hasher("blake3")

    def hash_path(self, path, threads):
        self.files.append(os.path.basename(path))
        return self._blake3.hash_path(path, threads)


class Project:
    """A source folder with the two rules and a node store beside it."""

    def __init__(self, root, **rules):
        self.root = root
        self.rules = rules
        self.write(**rules)

    def write(
        self,
        *,
        a=A_TEMPLATE,
        b=B_TEMPLATE,
        b_name="upper",
        b_param="text",
        b_module="flow_b",
        b_body=None,
        b_prelude="",
    ):
        self.rules = dict(
            a=a,
            b=b,
            b_name=b_name,
            b_param=b_param,
            b_module=b_module,
            b_body=b_body,
            b_prelude=b_prelude,
        )
        src = self.root / "src"
        src.mkdir(parents=True, exist_ok=True)
        # A rewrite of equal size within one second would reuse stale bytecode.
        shutil.rmtree(src / "__pycache__", ignore_errors=True)
        for old in src.glob("flow_*.py"):
            old.unlink()
        (src / "flow_a.py").write_text(
            HEADER + "@nf.command\ndef make_text(word: str):\n"
            f"    text = nf.outputs(Text)\n    nf.shell({a!r})\n    return text\n"
        )
        body = (
            b_body
            or f"    up = nf.outputs(Upper)\n    nf.shell({b!r})\n    return up\n"
        )
        (src / f"{b_module}.py").write_text(
            HEADER + b_prelude + f"@nf.command\ndef {b_name}({b_param}: Text):\n" + body
        )

    def pipeline(self, word="hello"):
        src = self.root / "src"
        flow_a = load_module(src / "flow_a.py", kind="test")
        flow_b = load_module(src / f"{self.rules['b_module']}.py", kind="test")
        P = Pipeline(DAG(self.root / "nodes"))
        P.text = flow_a.make_text(P, word=word)
        P.up = getattr(flow_b, self.rules["b_name"])(P, P.text)
        P.finish()
        P.dag.require(P.sinks())
        return P

    def run(self, word="hello", *, force_a=False, **options):
        """Run once; return the pipeline and whether A and B ran or were cached."""
        P = self.pipeline(word)
        if force_a:
            options["forced_stale_call_keys"] = {P.text.rule_call.relative_path}
        report = run(P.dag, **options)

        def outcome(node):
            event = report[node.rule_call.relative_path.as_posix()]
            return "cached" if event.cached else "ran"

        return P, {"A": outcome(P.text), "B": outcome(P.up)}


def _past_tick():
    """Wait out the timestamp tick in which a fresh edit is hashed twice."""
    time.sleep(2 * hashers._FINE_TICK_NS / 1e9)


@pytest.fixture
def done(tmp_path):
    project = Project(tmp_path / "project")
    first, outcome = project.run()
    assert outcome == {"A": "ran", "B": "ran"}
    assert first.up.path.read_text() == "HELLO\n"
    return project, first


def test_nothing_changed_reads_no_file(done):
    project, _ = done
    reads = Reads()

    _, outcome = project.run(hasher=reads)

    assert outcome == {"A": "cached", "B": "cached"}
    assert reads.files == []


def test_touched_parent_is_rehashed_once_then_trusted(done):
    project, first = done
    first.text.path.touch()
    _past_tick()
    reads, again = Reads(), Reads()

    _, outcome = project.run(hasher=reads)
    project.run(hasher=again)

    assert outcome == {"A": "cached", "B": "cached"}
    assert reads.files == ["text.txt"]
    assert again.files == []


def test_edited_parent_output_reruns_only_the_child(done):
    """The producing call never checks its own bytes; its children do."""
    project, first = done
    first.text.path.write_text("bye\n")

    P, outcome = project.run()

    assert outcome == {"A": "cached", "B": "ran"}
    assert P.text.path.read_text() == "bye\n"
    assert P.up.path.read_text() == "BYE\n"


def test_deleted_child_output_reruns_the_child(done):
    project, first = done
    first.up.path.unlink()

    _, outcome = project.run()

    assert outcome == {"A": "cached", "B": "ran"}


def test_deleted_parent_output_reruns_the_parent_only(done):
    """The rebuilt parent has identical bytes, so the child stays cached."""
    project, first = done
    first.text.path.unlink()

    _, outcome = project.run()

    assert outcome == {"A": "ran", "B": "cached"}


def test_changed_argument_runs_both_in_new_folders(done):
    project, first = done

    P, outcome = project.run(word="bye")

    assert outcome == {"A": "ran", "B": "ran"}
    assert P.text.rule_call.relative_path != first.text.rule_call.relative_path
    assert P.up.rule_call.relative_path != first.up.rule_call.relative_path
    assert first.up.path.read_text() == "HELLO\n"  # still valid for word="hello"


def test_changed_parent_template_reruns_both_in_place(done):
    project, first = done
    project.write(a="echo {word}! > {text}")

    P, outcome = project.run()

    assert outcome == {"A": "ran", "B": "ran"}
    assert P.text.rule_call.relative_path == first.text.rule_call.relative_path
    assert P.up.path.read_text() == "HELLO!\n"


def test_parent_template_with_same_bytes_keeps_the_child(done):
    project, _ = done
    project.write(a="printf '%s\\n' {word} > {text}")

    _, outcome = project.run()

    assert outcome == {"A": "ran", "B": "cached"}


def test_changed_child_template_reruns_only_the_child(done):
    project, first = done
    project.write(b="tr a-z A-Z < {text} > {up}; true")

    P, outcome = project.run()

    assert outcome == {"A": "cached", "B": "ran"}
    assert P.up.rule_call.relative_path == first.up.rule_call.relative_path


def test_comment_docstring_and_refactor_rerun_nothing(done):
    """A body that builds the same template has the same recipe."""
    project, _ = done
    project.write(
        b_prelude=(
            "# Built in two steps; the template comes out the same.\n"
            'SHOUT = "tr a-z A-Z < {text}" + " > {up}"\n\n\n'
        ),
        b_body=(
            '    """Shout the text."""\n'
            "    up = nf.outputs(Upper)  # the only output\n"
            "    nf.shell(SHOUT)\n"
            "    return up\n"
        ),
    )

    _, outcome = project.run()

    assert outcome == {"A": "cached", "B": "cached"}


def test_renamed_parameter_keeps_the_folder_and_reruns(done):
    """Arguments count by position; the recipe records parameter names."""
    project, first = done
    project.write(b_param="src", b="tr a-z A-Z < {src} > {up}")

    P = project.pipeline()
    (reason,) = plan_execution(P.dag).reasons[P.up.rule_call.relative_path]
    P, outcome = project.run()

    assert reason["kind"] == "recipe_changed"
    assert set(reason["changes"]) == {"parameters", "template"}
    assert outcome == {"A": "cached", "B": "ran"}
    assert P.up.rule_call.relative_path == first.up.rule_call.relative_path


@pytest.mark.parametrize(
    "change", [{"b_name": "shout"}, {"b_module": "flow_c"}], ids=["renamed", "moved"]
)
def test_renamed_or_moved_function_gets_a_new_folder(done, change):
    project, first = done
    project.write(**change)

    P, outcome = project.run()

    assert outcome == {"A": "cached", "B": "ran"}
    assert P.up.rule_call.relative_path != first.up.rule_call.relative_path


def test_unfinished_child_attempt_reruns_it(done):
    """A started attempt deletes the commit record; a crash leaves it missing."""
    project, first = done
    first.up.rule_call.discard_commit()
    first.up.path.write_text("HAL")

    P, outcome = project.run()

    assert outcome == {"A": "cached", "B": "ran"}
    assert P.up.path.read_text() == "HELLO\n"


def test_invalidated_parent_reruns_and_the_child_stays(done):
    project, _ = done

    _, outcome = project.run(force_a=True)

    assert outcome == {"A": "ran", "B": "cached"}


def test_moved_project_rehashes_nothing(done, tmp_path):
    """A rename keeps inodes, so every stored stat signature still matches."""
    project, _ = done
    project.root = project.root.rename(tmp_path / "moved")
    reads = Reads()

    _, outcome = project.run(hasher=reads)

    assert outcome == {"A": "cached", "B": "cached"}
    assert reads.files == []


def test_copied_project_rehashes_each_parent_once(done, tmp_path):
    """New inodes break every stat signature; the bytes are unchanged."""
    project, _ = done
    shutil.copytree(project.root, tmp_path / "copy", symlinks=True)
    copy = Project(tmp_path / "copy", **project.rules)
    _past_tick()
    reads, again = Reads(), Reads()

    _, outcome = copy.run(hasher=reads)
    copy.run(hasher=again)

    assert outcome == {"A": "cached", "B": "cached"}
    assert reads.files == ["text.txt"]  # upper.txt has no consumer to ask
    assert again.files == []


def test_hasher_switch_reruns_the_child_once(done):
    project, _ = done

    _, switched = project.run(hasher="sha256")
    _, after = project.run(hasher="sha256")

    assert switched == {"A": "cached", "B": "ran"}
    assert after == {"A": "cached", "B": "cached"}


def test_explain_cannot_decide_after_an_edit(done):
    """Explain may not read whole files, so an edited parent stays unchecked."""
    project, first = done
    first.text.path.write_text("bye\n")

    P = project.pipeline()
    plan = plan_execution(P.dag, hash_untrusted_parents=False)

    assert plan.verdicts[P.text.rule_call.relative_path] is Verdict.UP_TO_DATE
    key = P.up.rule_call.relative_path
    assert plan.verdicts[key] is Verdict.UNDECIDED
    assert plan.reasons[key][0]["kind"] == "parent_hash_unchecked"
