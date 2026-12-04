"""A call's provenance hash: rule name and location, arguments, parent lineage."""

import shutil
import subprocess
import sys

import pytest
import tomlkit

import necroflow as nf
from necroflow import DAG, Inputs, Node, Outputs, Pipeline
from necroflow.config import load_module
from necroflow.rules import Command


class Result(Node):
    filename = "result.txt"


def test_arguments_select_the_provenance_folder(tmp_path):
    rule = Command._create(
        "produce",
        Inputs(value=str),
        Outputs(result=Result),
        "printf {value} > {result}",
    )
    pipeline = Pipeline(DAG(tmp_path))

    first = rule(pipeline, value="first")
    second = rule(pipeline, value="second")

    assert first.provenance_hash != second.provenance_hash
    assert len(first.provenance_hash) == 64
    assert first.relative_path == first.path.relative_to(tmp_path)
    assert first.rule_call.relative_path.parts == ("produce", first.provenance_hash)


def test_same_name_location_and_arguments_must_share_a_recipe(tmp_path):
    pipeline = Pipeline(DAG(tmp_path))
    Command._create(
        "produce", Inputs(value=str), Outputs(result=Result), "touch {result}"
    )(pipeline, value="same")
    other = Command._create(
        "produce",
        Inputs(value=str),
        Outputs(result=Result),
        "printf changed > {result}",
    )

    with pytest.raises(ValueError, match="different recipes"):
        other(pipeline, value="same")
    assert other(pipeline, value="different").path.name == "result.txt"


def _load(tmp_path, source, name="located_rules"):
    # A rewrite of equal size within one second would reuse the stale bytecode.
    shutil.rmtree(tmp_path / "__pycache__", ignore_errors=True)
    path = tmp_path / f"{name}.py"
    path.write_text(
        "from necroflow import command, outputs, shell\n"
        "from test_identity import Result\n" + source
    )
    return load_module(path, kind="test")


def test_parameter_renames_and_unused_defaults_keep_the_folder(tmp_path):
    """Arguments count by position with defaults filled, never by name."""
    before = _load(
        tmp_path,
        "@command\ndef build(label: str, mode: str = 'fast'):\n"
        "    result = outputs(Result)\n"
        "    shell('echo {label} {mode} > {result}')\n    return result\n",
    ).build
    after = _load(
        tmp_path,
        "@command\ndef build(name: str, speed: str = 'slow'):\n"
        "    result = outputs(Result)\n"
        "    shell('echo {name} {speed} > {result}')\n    return result\n",
    ).build

    original = before(Pipeline(DAG(tmp_path / "nodes")), label="x")
    renamed = after(Pipeline(DAG(tmp_path / "nodes")), name="x", speed="fast")
    defaulted = after(Pipeline(DAG(tmp_path / "nodes")), name="x")
    explicit = before(Pipeline(DAG(tmp_path / "nodes")), label="x", mode="fast")

    assert renamed.provenance_hash == original.provenance_hash
    assert explicit.provenance_hash == original.provenance_hash
    assert defaulted.provenance_hash != original.provenance_hash
    assert renamed.rule_call.recipe()["parameters"] == ["name", "speed"]
    assert original.rule_call.recipe()["parameters"] == ["label", "mode"]


def test_location_separates_equally_named_rules(tmp_path):
    body = (
        "@command\ndef build(label: str = 'x'):\n"
        "    result = outputs(Result)\n"
        "    shell('touch {result}')\n    return result\n"
    )
    first = _load(tmp_path, body, "first_rules").build
    second = _load(tmp_path, body, "second_rules").build

    assert first.location == "first_rules.build"
    pipeline = Pipeline(DAG(tmp_path / "nodes"))
    assert first(pipeline).provenance_hash != second(pipeline).provenance_hash


def test_parents_are_identified_by_lineage_and_output_position(tmp_path):
    class Left(Node):
        filename = "left.txt"

    class Right(Node):
        filename = "right.txt"

    pair = Command._create(
        "pair", Inputs(v=str), Outputs(left=Left, right=Right), "touch {left} {right}"
    )
    use = Command._create(
        "use", Inputs(item=Left | Right), Outputs(result=Result), "cp {item} {result}"
    )
    pipeline = Pipeline(DAG(tmp_path))
    left, right = pair(pipeline, v="x")

    assert use(pipeline, left).provenance_hash != use(pipeline, right).provenance_hash


def test_script_and_cli_runs_share_a_location(tmp_path):
    """`python workflow.py` must not move calls away from the CLI's folders."""
    script = tmp_path / "workflow_main.py"
    script.write_text(
        "import necroflow as nf\n"
        "class Out(nf.Node):\n    filename = 'out.txt'\n"
        "@nf.command\ndef make(v: str = 'x'):\n"
        "    out = nf.outputs(Out)\n    nf.shell('touch {out}')\n    return out\n"
        "if __name__ == '__main__':\n"
        "    print(make.location)\n"
    )
    printed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=True
    ).stdout.strip()

    assert printed == "workflow_main.make"
    assert load_module(script, kind="test").make.location == printed


def test_builtin_rules_are_located_by_their_node_type(tmp_path):
    class Config(Node):
        filename = "config.toml"

    pipeline = Pipeline(DAG(tmp_path))
    node = nf.text_file(Config, "x", pipeline=pipeline)

    assert node.rule_call.rule.location == (
        "necroflow.text_file:test_identity."
        "test_builtin_rules_are_located_by_their_node_type.<locals>.Config"
    )


def test_success_metadata_records_identity_recipe_and_parent_keys(tmp_path):
    class State(Node):
        filename = "state.sqlite3"

    source_rule = Command._create(
        "state", Inputs(value=str), Outputs(state=State), "touch {state}"
    )
    consume_rule = Command._create(
        "consume", Inputs(state=State), Outputs(result=Result), "touch {result}"
    )
    dag = DAG(tmp_path)
    pipeline = Pipeline(dag)
    pipeline.state = source_rule(pipeline, value="x")
    pipeline.result = consume_rule(pipeline, pipeline.state)
    dag.require([pipeline.result])

    dag.run()

    source_metadata = tomlkit.parse(
        (pipeline.state.path.parent / ".rip" / "dependencies.toml").read_text()
    )
    result_metadata = tomlkit.parse(
        (pipeline.result.path.parent / ".rip" / "dependencies.toml").read_text()
    )
    assert source_metadata["outputs"][0]["filename"] == "state.sqlite3"
    assert source_metadata["rule"] == "state"
    assert source_metadata["identity"]["format"] == "v5"
    assert source_metadata["identity"]["provenance_hash"] == (
        pipeline.state.provenance_hash
    )
    assert source_metadata["recipe"]["template"] == "touch {state}"
    assert result_metadata["parents"][0]["node_key"] == (
        pipeline.state.relative_path.as_posix()
    )
    assert set(result_metadata["parents"][0]) == {"node_key", "consumed_hash"}
    assert result_metadata["parents"][0]["consumed_hash"].startswith("blake3:")


def test_module_name_is_stable_across_loader_purposes(tmp_path):
    pipeline_file = tmp_path / "pipeline.py"
    pipeline_file.write_text(
        "from necroflow import Inputs, Node, Outputs\nfrom necroflow.rules import Command\nclass Result(Node):\n    filename = 'result.txt'\nproduce = Command._create('produce', Inputs(value=str), Outputs(result=Result), 'touch {result}')\n"
    )

    runtime = load_module(pipeline_file, kind="pipeline")
    other = load_module(pipeline_file, kind="inspection")

    assert runtime.Result.__module__ == "pipeline"
    assert other.Result.__module__ == "pipeline"
