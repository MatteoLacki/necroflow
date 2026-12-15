"""`run --preflight`: what calls that would run still need from outside."""

import textwrap

import pytest

from necroflow import DAG, Node, Pipeline, command, outputs, shell, symlink, workflow
from necroflow.cli import main
from necroflow.containers import Container
from necroflow.planning import plan_execution
from necroflow.preflight import check_ready, tagged_tools


class Source(Node):
    filename = "source.txt"


class Result(Node):
    filename = "result.txt"


@command
def tagged(source: Source):
    result = outputs(Result)
    shell("{tool:nf-missing-tool} {source} > {result}")
    return result


@command
def untagged(source: Source):
    result = outputs(Result)
    shell("nf-missing-untagged {source} > {result}")
    return result


@command
def copied(source: Source):
    result = outputs(Result)
    shell("{tool:cat} {source} > {result}")
    return result


@command
def boxed(source: Source, env: Container):
    result = outputs(Result)
    shell("{env}: {tool:nf-in-image} {source} > {result}")
    return result


IMAGE = "example/tool@sha256:" + "0" * 64


def _plan(tmp_path, build):
    dag = DAG(tmp_path / "nodes")
    P = Pipeline(dag)
    workflow(build)(P)
    P.finish()
    dag.require(P.sinks())
    return dag, plan_execution(dag)


def _codes(findings):
    return [(f["code"], f["severity"]) for f in findings]


def _found_except(*missing):
    return lambda program: None if program in missing else f"/usr/bin/{program}"


def test_tool_tag_renders_the_program_name(tmp_path):
    source = tmp_path / "in.txt"
    source.write_text("x")
    dag, _ = _plan(tmp_path, lambda P: setattr(P, "r", tagged(symlink(Source, source))))
    call = next(c for c in dag.calls.values() if c.rule is tagged)
    assert call.resolve().startswith("nf-missing-tool ")


def test_tool_tag_needs_a_program(tmp_path):
    @command
    def bare(source: Source):
        result = outputs(Result)
        shell("{tool} {source} > {result}")
        return result

    with pytest.raises(ValueError, match="tool placeholder requires a program"):
        _plan(tmp_path, lambda P: bare(symlink(Source, tmp_path / "in.txt")))


def test_tool_is_a_reserved_input_name():
    with pytest.raises(ValueError, match="reserved command placeholder"):

        @command
        def clash(tool: str):
            result = outputs(Result)
            shell("echo {tool} > {result}")
            return result


def test_tagged_tools_lists_each_tag_once_in_order():
    assert tagged_tools("{tool:a} x | {tool:b} {in} | {tool:a}") == ("a", "b")
    assert tagged_tools("samtools sort {bam} | gzip") == ()


def test_missing_external_input_is_an_error(tmp_path):
    _dag, plan = _plan(
        tmp_path,
        lambda P: setattr(P, "r", copied(symlink(Source, tmp_path / "gone.txt"))),
    )
    findings = check_ready(plan, which=_found_except())
    assert _codes(findings) == [("NF_EXTERNAL_INPUT_MISSING", "error")]
    assert "gone.txt" in findings[0]["message"]


def test_present_external_input_passes(tmp_path):
    source = tmp_path / "in.txt"
    source.write_text("x")
    _dag, plan = _plan(
        tmp_path, lambda P: setattr(P, "r", copied(symlink(Source, source)))
    )
    assert check_ready(plan, which=_found_except()) == []


def test_missing_tagged_tool_is_an_error_and_untagged_ones_are_not_checked(
    tmp_path,
):
    source = tmp_path / "in.txt"
    source.write_text("x")

    def build(P):
        src = symlink(Source, source)
        P.a = tagged(src)
        P.b = untagged(src)

    _dag, plan = _plan(tmp_path, build)
    findings = check_ready(
        plan, which=_found_except("nf-missing-tool", "nf-missing-untagged")
    )
    assert _codes(findings) == [("NF_EXECUTABLE_NOT_FOUND", "error")]
    assert "nf-missing-tool" in findings[0]["message"]


def test_each_program_is_checked_once_across_a_loop(tmp_path):
    looked_up = []

    def which(program):
        looked_up.append(program)
        return None if program == "nf-missing-tool" else f"/usr/bin/{program}"

    def build(P):
        for i in range(5):
            source = tmp_path / f"in{i}.txt"
            source.write_text(str(i))
            P[f"r{i}"] = tagged(symlink(Source, source))

    _dag, plan = _plan(tmp_path, build)
    findings = check_ready(plan, which=which)
    assert looked_up.count("nf-missing-tool") == 1
    assert len(findings) == 1


def test_cached_calls_are_not_checked(tmp_path):
    source = tmp_path / "in.txt"
    source.write_text("x")
    dag, _first = _plan(
        tmp_path, lambda P: setattr(P, "r", copied(symlink(Source, source)))
    )
    dag.run()

    # Everything is cached now, so even "no program exists anywhere" is fine.
    replan = plan_execution(dag, hash_untrusted_parents=False)
    assert check_ready(replan, which=lambda program: None) == []


def test_docker_calls_check_docker_not_their_programs(tmp_path):
    source = tmp_path / "in.txt"
    source.write_text("x")
    env = Container(IMAGE, "linux/amd64")
    _dag, plan = _plan(
        tmp_path, lambda P: setattr(P, "r", boxed(symlink(Source, source), env=env))
    )

    no_docker = check_ready(plan, which=_found_except("docker", "nf-in-image"))
    assert _codes(no_docker) == [("NF_CONTAINER_RUNTIME_UNAVAILABLE", "error")]

    not_pulled = check_ready(
        plan,
        which=_found_except("nf-in-image"),
        container_image_local=lambda runtime, image: False,
    )
    assert _codes(not_pulled) == [("NF_CONTAINER_IMAGE_NOT_LOCAL", "warning")]

    ready = check_ready(
        plan,
        which=_found_except("nf-in-image"),
        container_image_local=lambda runtime, image: True,
    )
    assert ready == []


def test_podman_calls_check_podman(tmp_path):
    """Preflight checks the runtime a call launches, not always docker."""
    source = tmp_path / "in.txt"
    source.write_text("x")
    env = Container(IMAGE, "linux/amd64", runtime="podman")
    _dag, plan = _plan(
        tmp_path, lambda P: setattr(P, "r", boxed(symlink(Source, source), env=env))
    )

    no_podman = check_ready(plan, which=_found_except("podman", "nf-in-image"))
    assert _codes(no_podman) == [("NF_CONTAINER_RUNTIME_UNAVAILABLE", "error")]
    assert "podman is not on PATH" in no_podman[0]["message"]

    inspected = []
    ready = check_ready(
        plan,
        which=_found_except("docker", "nf-in-image"),
        container_image_local=lambda runtime, image: inspected.append(runtime) or True,
    )
    assert ready == [] and inspected == ["podman"]


PIPELINE_SRC = textwrap.dedent("""\
    from necroflow import Node, command, outputs, shell, symlink

    class Source(Node): filename = "source.txt"
    class Result(Node): filename = "result.txt"

    @command
    def copy(source: Source):
        result = outputs(Result)
        shell("{tool:cat} {source} > {result}")
        return result

    def factory(P, cfg):
        P.result = copy(P, symlink(Source, cfg["input"], pipeline=P))
""")


def _job(tmp_path, input_path):
    pipe = tmp_path / "pipe.py"
    pipe.write_text(PIPELINE_SRC)
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{pipe}:factory"\ninput = "{input_path}"\n')
    return job


def test_cli_preflight_fails_on_missing_input_and_runs_nothing(tmp_path, capsys):
    outdir = tmp_path / "out"
    job = _job(tmp_path, tmp_path / "gone.txt")
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "--nodes-dir",
                str(outdir),
                "--results-dir",
                str(outdir),
                "--preflight",
                str(job),
            ]
        )
    assert exc.value.code == 1
    assert "NF_EXTERNAL_INPUT_MISSING" in capsys.readouterr().out
    assert not list(outdir.rglob("result.txt"))


def test_cli_preflight_ok(tmp_path, capsys):
    source = tmp_path / "in.txt"
    source.write_text("x")
    outdir = tmp_path / "out"
    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--preflight",
            str(_job(tmp_path, source)),
        ]
    )
    assert "preflight: ok" in capsys.readouterr().out
    assert not list(outdir.rglob("result.txt"))
