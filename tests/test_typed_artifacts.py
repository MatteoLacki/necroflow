"""Concrete artifact classes unify runtime objects and declaration annotations."""

from necroflow import shell

import shlex
from pathlib import Path

import pytest

from necroflow import (
    Command,
    DAG,
    Node,
    Pipeline,
    Resource,
    command,
    outputs,
    run,
    workflow,
)
from necroflow.rules import Inputs, Outputs


class Raw(Node):
    __module__ = "typed_artifact_baseline"
    filename = "raw.txt"

    def quoted_path(self) -> str:
        return shlex.quote(str(self.path))


class Done(Node):
    __module__ = "typed_artifact_baseline"
    filename = "done.txt"


class SpecializedRaw(Raw):
    filename = "special.txt"


@command
def make(text: str = "hello") -> Raw:
    raw = outputs(Raw)
    shell("echo {text} > {raw}")
    return raw


@command
def process(raw: Raw, /, count: int = 1, *, threads: Resource[int] = 1) -> Done:
    done = outputs(Done)

    def build_command():
        assert isinstance(raw, Raw)
        assert type(done) is Done
        return f"cat {raw.quoted_path()} > {shlex.quote(str(done.path))}"

    shell(build_command())

    return done


def test_concrete_artifacts_and_signature_binding(tmp_path):
    """Artifacts keep their class/methods; calls respect ordinary parameter kinds."""
    pipeline = Pipeline(DAG(tmp_path / "space here"))
    raw = make(pipeline, "hello")
    assert type(raw) is Raw
    assert not hasattr(raw, "node_type")
    pipeline.done = process(pipeline, raw, 2, threads=1)
    with pytest.raises(TypeError, match="positional only|positional-only"):
        process(pipeline, raw=raw)
    with pytest.raises(TypeError, match="too many positional"):
        process(pipeline, raw, 2, 1)
    with pytest.raises(TypeError, match="expected"):
        process(pipeline, raw, "bad")
    pipeline.finish()
    pipeline.dag.require(pipeline.sinks())
    run(pipeline.dag)
    assert pipeline.done.path.read_text() == "hello\n"


def test_scoped_subtype_and_keyword_only_input(tmp_path):
    """Scoped calls retain subclass acceptance and keyword-only dependencies."""

    @command
    def special() -> SpecializedRaw:
        raw = outputs(SpecializedRaw)
        shell("touch {raw}")
        return raw

    @command
    def keyword_input(*, raw: Raw) -> Done:
        done = outputs(Done)
        shell("cp {raw} {done}")
        return done

    @workflow
    def build(pipeline: Pipeline):
        raw = special()
        pipeline.done = keyword_input(raw=raw)
        assert process(raw).parents == [raw]
        with pytest.raises(TypeError, match="too many positional"):
            keyword_input(raw)

    pipeline = Pipeline(DAG(tmp_path))
    build(pipeline)
    assert isinstance(pipeline.done.parents[0], Raw)
    assert type(pipeline.done.parents[0]) is SpecializedRaw


def test_provenance_hashes_match_v5_fixture(tmp_path):
    """Pin the v5 encoding: an accidental change would move every cached call."""
    pipeline = Pipeline(DAG(tmp_path))
    raw = Command._create(
        "source", Inputs(text=str), Outputs(raw=Raw), "echo {text} > {raw}"
    )(pipeline, text="hello")
    done = Command._create(
        "copy", Inputs(raw=Raw), Outputs(done=Done), "cp {raw} {done}"
    )(pipeline, raw)
    assert [node.provenance_hash for node in (raw, done)] == [
        "cb05b05f06452073eaacc088d0dbeff2f21b4e2cd6a0147be1279b981fce1be9",
        "c6332f8c3633ab7e5b60784f9a99c7adb1c921800edee87290f41b45b00bd0ea",
    ]


def test_unpack_outputs_in_nested_builder(tmp_path):
    """Tuple declarations bind typed artifacts and retain return order."""

    @command
    def pair():
        raw, done = outputs(Raw, Done)

        def build_command():
            assert type(raw) is Raw
            assert type(done) is Done
            return f"echo raw > {raw.quoted_path()}; echo done > {shlex.quote(str(done.path))}"

        shell(build_command())

        return done, raw

    pipeline = Pipeline(DAG(tmp_path))
    done, raw = pair(pipeline)
    assert type(done) is Done
    assert type(raw) is Raw
    pipeline.done = done
    pipeline.finish()
    pipeline.dag.require(pipeline.sinks())
    run(pipeline.dag)
    assert done.path.read_text() == "done\n"
    assert raw.path.read_text() == "raw\n"


def test_unpack_outputs_rejects_mismatches():
    """Reject unpacking whose names cannot correspond to declared types."""
    with pytest.raises(ValueError, match="one name per positional Node"):

        @command
        def mismatched():
            raw, done = outputs(Raw)
            shell("touch {raw} {done}")
            return raw, done

    with pytest.raises(ValueError, match="duplicate output declaration"):

        @command
        def duplicate():
            raw, raw = outputs(Raw, Done)
            shell("touch {raw}")
            return raw

    with pytest.raises(ValueError, match="one name per positional Node"):

        @command
        def packed():
            raw = outputs(Raw, Done)
            shell("touch {raw}")
            return raw
