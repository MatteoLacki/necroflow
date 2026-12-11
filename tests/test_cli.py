"""Tests for CLI internals: _materialize_results, manifest keys, main()."""

from necroflow.rules import Constraints, Inputs, Outputs, Command

from necroflow.cli import _newest_snapshot
import logging
import json
import os
import re
import sys
import shutil
import subprocess
import fcntl
import textwrap
import time
import tomlkit
import pytest

import necroflow.cli as cli_core
from necroflow.config import iter_job_configs
from necroflow.planning import plan_execution
from necroflow.graphs import render_dot
from pathlib import Path
from necroflow import Node, Pipeline, DAG, command, outputs, shell
from necroflow.cli import (
    _materialize_results,
    _graph_payload,
    _resolve_request,
    main,
)


class Out(Node):
    filename = "out.txt"


class Log(Node):
    filename = "run.log"


R_step1 = Command._create("step1", Inputs(v=str), Outputs(out=Out), "echo {v} > {out}")
R_step2 = Command._create(
    "step2", Inputs(out=Out), Outputs(log=Log), "cat {out} > {log}"
)


def _make_pipeline_with_outputs(tmp_path) -> tuple[Pipeline, Path]:
    """Build a pipeline and create real output files."""
    P = Pipeline(DAG(tmp_path))
    P.out = R_step1(P, v="hello")
    P.log = R_step2(P, P.out)
    for node in P.nodes:
        node.path.parent.mkdir(parents=True, exist_ok=True)
        node.path.write_text(node.output_name)
    P.finish()
    return P, tmp_path


# ── result materialization ────────────────────────────────────────────────────


def test_combo_dir_created(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]
    _materialize_results(outdir, combos)
    assert (outdir / "run1").is_dir()


def test_requested_outputs_are_copied_as_regular_files(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]
    _materialize_results(outdir, combos)
    combo_dir = outdir / "run1"
    results = list(combo_dir.rglob("*.txt")) + list(combo_dir.rglob("*.log"))
    assert results
    assert all(f.is_file() and not f.is_symlink() for f in results)


def test_copy_path_uses_requested_label_and_filename(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]

    _materialize_results(outdir, combos)

    result = _newest_snapshot(outdir / "run1") / "log" / "run.log"
    assert result.is_file()
    assert not result.is_symlink()
    assert result.read_bytes() == P.log.path.read_bytes()


def test_materialization_preserves_intentional_symlink_outputs(tmp_path):
    pipeline, outdir = _make_pipeline_with_outputs(tmp_path)
    target = tmp_path / "external.log"
    target.write_text("external")
    pipeline.log.path.unlink()
    pipeline.log.path.symlink_to(target.resolve())

    _materialize_results(outdir, [("run1", pipeline, _resolve_request(pipeline, None))])

    result = _newest_snapshot(outdir / "run1") / "log" / "run.log"
    assert result.is_symlink()
    assert result.resolve() == target


def test_copy_uses_clone_option_instead_of_gnu_reflink_on_macos(tmp_path, monkeypatch):
    commands = []
    monkeypatch.setattr(cli_core.sys, "platform", "darwin")
    monkeypatch.setattr(
        cli_core.subprocess,
        "run",
        lambda command, check: commands.append((command, check)),
    )

    cli_core._copy_result(tmp_path / "source", tmp_path / "destination")

    assert commands == [
        (
            [
                "cp",
                "-a",
                "-c",
                str(tmp_path / "source"),
                str(tmp_path / "destination"),
            ],
            True,
        )
    ]


def test_skips_missing_outputs(tmp_path):
    P = Pipeline(DAG(tmp_path))
    P.out = R_step1(P, v="hello")
    # do NOT create the output file
    P.finish()
    combos = [("run1", P, _resolve_request(P, None))]
    _materialize_results(results_dir=tmp_path, combos=combos)
    combo_dir = tmp_path / "run1"
    assert combo_dir.is_dir()  # dir still created
    assert not any(combo_dir.rglob("*.txt"))


def test_results_can_use_separate_nodes_and_results_dirs(tmp_path):
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"
    P, _ = _make_pipeline_with_outputs(nodes_dir)

    _materialize_results(results_dir, [("run1", P, _resolve_request(P, None))])

    result = _newest_snapshot(results_dir / "run1") / "log" / "run.log"
    assert result.is_file() and not result.is_symlink()
    assert result.read_bytes() == P.log.path.read_bytes()
    content = (_newest_snapshot(results_dir / "run1") / "manifest.toml").read_text()
    doc = tomlkit.parse(content)
    assert doc["outputs"]["log"]["path"] == "log/run.log"
    assert doc["outputs"]["log"]["origin_node_key"] == P.log.relative_path.as_posix()
    content_hash = doc["outputs"]["log"]["content_hash"]
    assert (
        content_hash.startswith("blake3:") and len(content_hash) == len("blake3:") + 64
    )


def test_materialization_rejects_malformed_manifest(tmp_path):
    """Without a readable manifest, Necroflow cannot safely identify owned copies."""

    pipeline, outdir = _make_pipeline_with_outputs(tmp_path)
    combo_dir = outdir / "run1"
    combo_dir.mkdir()
    (combo_dir / "manifest.toml").write_text("not = [valid")

    with pytest.raises(ValueError, match="cannot read result manifest"):
        _materialize_results(
            outdir, [("run1", pipeline, _resolve_request(pipeline, None))]
        )


def test_materialization_removes_results_published_before_snapshots(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combo_dir = outdir / "run1"
    stale = combo_dir / "step2" / "abc123" / "run.log"
    stale.parent.mkdir(parents=True)
    stale.write_text("stale")
    (combo_dir / "manifest.toml").write_text(
        '[outputs]\nlog = "step2/abc123/run.log"\n'
    )
    (combo_dir / "execution.toml").write_text("")
    unmanaged = combo_dir / "notes.txt"
    unmanaged.write_text("mine")

    _materialize_results(outdir, [("run1", P, _resolve_request(P, None))])

    assert not stale.exists()
    assert not (combo_dir / "step2").exists()
    assert not (combo_dir / "manifest.toml").exists()
    assert not (combo_dir / "execution.toml").exists()
    assert unmanaged.read_text() == "mine"
    assert (_newest_snapshot(combo_dir) / "log" / "run.log").is_file()


# ── manifest ─────────────────────────────────────────────────────────────────


def test_manifest_created(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]
    _materialize_results(outdir, combos)
    assert (_newest_snapshot(outdir / "run1") / "manifest.toml").exists()


def test_manifest_keys_are_requested_labels(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    sinks = _resolve_request(P, None)
    combos = [("run1", P, sinks)]
    _materialize_results(outdir, combos)
    content = (_newest_snapshot(outdir / "run1") / "manifest.toml").read_text()
    doc = tomlkit.parse(content)
    keys = set(doc["outputs"].keys())
    # The sink has the local label "log" (the last assignment in this Pipeline).
    assert "log" in keys


def test_aliases_of_one_sink_create_distinct_requested_results(tmp_path):
    P = Pipeline(DAG(tmp_path))
    P.primary = R_step1(P, v="hello")
    P.alias = P.primary
    P.primary.path.parent.mkdir(parents=True, exist_ok=True)
    P.primary.path.touch()

    P.finish()
    request = _resolve_request(P, None)
    _materialize_results(tmp_path, [("run1", P, request)])

    assert P.primary is P.alias
    assert (_newest_snapshot(tmp_path / "run1") / "primary" / "out.txt").is_file()
    assert not (
        _newest_snapshot(tmp_path / "run1") / "primary" / "out.txt"
    ).is_symlink()
    assert (_newest_snapshot(tmp_path / "run1") / "alias" / "out.txt").is_file()
    manifest = tomlkit.parse(
        (_newest_snapshot(tmp_path / "run1") / "manifest.toml").read_text()
    )
    assert set(manifest["outputs"]) == {"primary", "alias"}


def test_non_identifier_label_is_quoted_in_manifest(tmp_path):
    P = Pipeline(DAG(tmp_path))
    P["primary result"] = R_step1(P, v="hello")
    P["primary result"].path.parent.mkdir(parents=True, exist_ok=True)
    P["primary result"].path.touch()

    P.finish()
    _materialize_results(tmp_path, [("run1", P, _resolve_request(P, None))])

    manifest = tomlkit.parse(
        (_newest_snapshot(tmp_path / "run1") / "manifest.toml").read_text()
    )
    assert manifest["outputs"]["primary result"]["path"] == "primary result/out.txt"


def test_manifest_only_sinks(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    sinks = _resolve_request(P, None)
    combos = [("run1", P, sinks)]
    _materialize_results(outdir, combos)
    content = (_newest_snapshot(outdir / "run1") / "manifest.toml").read_text()
    doc = tomlkit.parse(content)
    keys = set(doc["outputs"].keys())
    # "out" is intermediate (P.out), "log" is the sink (P.log)
    assert "out" not in keys
    assert "log" in keys


def test_manifest_values_are_visible_result_paths(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]

    _materialize_results(outdir, combos)

    content = (_newest_snapshot(outdir / "run1") / "manifest.toml").read_text()
    doc = tomlkit.parse(content)
    assert doc["outputs"]["log"]["path"] == "log/run.log"


# ── snapshots ────────────────────────────────────────────────────────────────


def _snapshots(combo_dir: Path) -> list[str]:
    return sorted(
        path.name for path in combo_dir.iterdir() if not path.name.startswith(".")
    )


def test_snapshot_is_named_by_utc_creation_time(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)

    _materialize_results(outdir, [("run1", P, _resolve_request(P, None))])

    snapshot = _newest_snapshot(outdir / "run1")
    assert not snapshot.is_symlink()
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d-\d\d-\d\dZ", snapshot.name)
    assert _snapshots(outdir / "run1") == [snapshot.name]


def test_newest_snapshot_orders_by_time_then_suffix_and_skips_other_names(
    tmp_path,
):
    for name in [
        "2026-01-02T00-00-00Z",
        "2026-01-02T00-00-00Z-2",
        "2026-01-02T00-00-00Z-10",
        "2026-01-01T23-59-59Z-99",
        "latest",
        "2026-01-02T00-00-00Z-x",
        "9999-99-99T00-00-00Z",
    ]:
        (tmp_path / name).mkdir()

    assert _newest_snapshot(tmp_path).name == "2026-01-02T00-00-00Z-10"
    assert _newest_snapshot(tmp_path / "missing") is None


def test_changed_output_publishes_a_new_snapshot_and_keeps_the_old(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]
    combo_dir = outdir / "run1"
    _materialize_results(outdir, combos)
    first = _newest_snapshot(combo_dir).name
    P.log.path.write_text("changed")

    _materialize_results(outdir, combos)

    second = _newest_snapshot(combo_dir).name
    assert second != first
    assert _snapshots(combo_dir) == sorted([first, second])
    assert (combo_dir / first / "log" / "run.log").read_text() == "log"
    assert (combo_dir / second / "log" / "run.log").read_text() == "changed"


def test_unchanged_outputs_publish_no_new_snapshot(tmp_path):
    P, outdir = _make_pipeline_with_outputs(tmp_path)
    combos = [("run1", P, _resolve_request(P, None))]
    _materialize_results(outdir, combos)

    _materialize_results(outdir, combos)

    assert len(_snapshots(outdir / "run1")) == 1


# ── main() integration ───────────────────────────────────────────────────────

FACTORY_SRC = textwrap.dedent("""\

from necroflow import shell
from necroflow import Pipeline, Node, command, outputs
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
@command
def make_a(v: str):
    a = outputs(A)
    shell("touch {a}")
    return a
@command
def make_b(a: A):
    b = outputs(B)
    shell("touch {b}")
    return b
def factory(P, cfg):
    P.a = make_a(P, v=cfg["v"])
    P.b = make_b(P, P.a)
""")


@pytest.fixture
def factory_file(tmp_path):
    f = tmp_path / "pipe.py"
    f.write_text(FACTORY_SRC)
    return f


@pytest.fixture
def path_factory_file(tmp_path):
    f = tmp_path / "path_pipe.py"
    f.write_text(
        FACTORY_SRC.replace(
            "P.b = make_b(P, P.a)",
            'P["dataset/config"] = make_b(P, P.a)',
        )
    )
    return f


@pytest.fixture
def job_toml(tmp_path, factory_file):
    t = tmp_path / "job.toml"
    t.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    return t


def _real_output(outdir: Path, filename: str) -> Path:
    matches = [path for path in outdir.rglob(filename) if len(path.parent.name) == 64]
    assert len(matches) == 1
    return matches[0]


def test_workflow_return_value_errors_cleanly(tmp_path):
    """CLI workflows must mutate the supplied Pipeline and return None."""

    factory = tmp_path / "returning.py"
    factory.write_text("def factory(pipeline, config):\n    return config\n")
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nvalue = 1\n')

    with pytest.raises(
        SystemExit, match="must mutate the supplied Pipeline and return None"
    ):
        main(
            [
                "outputs",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )


def test_load_callable_rejects_non_callable_target(tmp_path):
    """A valid module path must still identify a callable target."""

    from necroflow.config import load_callable

    module = tmp_path / "values.py"
    module.write_text("target = 42\n")

    with pytest.raises(TypeError, match="target .* is not callable"):
        load_callable(f"{module}:target", kind="test")


def test_iter_job_configs_rejects_missing_job_file(tmp_path):
    """The Python config API must name a missing job file before parsing."""

    from necroflow.config import iter_job_configs

    missing = tmp_path / "missing.toml"
    with pytest.raises(FileNotFoundError, match="job file not found"):
        list(iter_job_configs(missing))


def test_main_parent_rebuild_policy(tmp_path, factory_file, capsys, caplog):
    """Run, dry-run, and explain agree: a rebuild with identical bytes does not cascade."""
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    a_path = _real_output(outdir, "a.txt")
    b_path = _real_output(outdir, "b.txt")
    a_mtime = a_path.stat().st_mtime
    b_mtime = b_path.stat().st_mtime

    options = [
        "--nodes-dir",
        str(outdir),
        "--results-dir",
        str(outdir),
        "--invalidate",
        "a",
    ]
    capsys.readouterr()
    main(["explain", "--json", *options, str(job)])
    calls = {call["rule"]: call for call in _json_stdout(capsys)["calls"]}
    assert calls["make_a"]["will_run"] is True
    assert calls["make_b"]["will_run"] is None
    assert calls["make_b"]["reasons"] == [{"kind": "parent_will_run"}]
    with caplog.at_level(logging.INFO, logger="necroflow"):
        main([*options, "--dry-run", str(job)])
    assert "1 would run" in caplog.text
    assert a_path.stat().st_mtime == a_mtime
    assert b_path.stat().st_mtime == b_mtime

    time.sleep(0.05)
    main([*options, str(job)])

    assert a_path.stat().st_mtime > a_mtime
    assert b_path.stat().st_mtime == b_mtime


def test_main_invalidate_child_reruns_only_child(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    a_path = _real_output(outdir, "a.txt")
    b_path = _real_output(outdir, "b.txt")
    a_mtime = a_path.stat().st_mtime
    b_mtime = b_path.stat().st_mtime

    time.sleep(0.05)
    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--invalidate",
            "b",
            str(job),
        ]
    )

    assert a_path.stat().st_mtime == a_mtime
    assert b_path.stat().st_mtime > b_mtime


def _built_files(outdir: Path, filename: str) -> list[Path]:
    return [p for p in outdir.rglob(filename) if not p.is_symlink()]


def test_cli_request_takes_precedence_over_job_requests(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["b"]\n'
    )
    outdir = tmp_path / "out"

    main(
        ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
        + ["--request", "a", str(job)]
    )

    assert _built_files(outdir, "a.txt")
    assert not _built_files(outdir, "b.txt")


def test_cli_pipeline_takes_precedence_over_job_pipeline(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text('".pipeline" = "missing.py:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"

    main(
        ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
        + ["--pipeline", f"{factory_file}:factory", str(job)]
    )

    assert _built_files(outdir, "b.txt")


def test_cli_pipeline_lets_a_job_omit_its_pipeline(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text('v = "hello"\n')
    outdir = tmp_path / "out"

    main(
        ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
        + ["--pipeline", f"{factory_file}:factory", "--request", "a", str(job)]
    )

    assert _built_files(outdir, "a.txt")
    assert not _built_files(outdir, "b.txt")


@pytest.mark.parametrize(
    ("grid", "flag", "value"),
    [
        ('".requests__grid" = [["a"], ["b"]]', "--request", "a"),
        (
            '".pipeline__grid" = ["one.py:factory", "two.py:factory"]',
            "--pipeline",
            None,
        ),
    ],
)
def test_cli_override_rejects_a_grid_over_the_overridden_key(
    tmp_path, factory_file, grid, flag, value
):
    job = tmp_path / "job.toml"
    pipeline = (
        "" if flag == "--pipeline" else f'".pipeline" = "{factory_file}:factory"\n'
    )
    job.write_text(f'{pipeline}v = "hello"\n{grid}\n')
    outdir = tmp_path / "out"
    value = value or f"{factory_file}:factory"

    with pytest.raises(SystemExit, match=f"varies .* which {flag}"):
        main(
            ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
            + [flag, value, str(job)]
        )


def _patched_configs(tmp_path, job_text, *patch_texts):
    job = tmp_path / "job.toml"
    job.write_text(job_text)
    patches = []
    for index, text in enumerate(patch_texts):
        patch = tmp_path / f"patch{index}.toml"
        patch.write_text(text)
        patches.append(patch)
    return [
        (job_config.label, job_config.config, job_config.request_labels)
        for job_config in iter_job_configs(job, patches=patches)
    ]


def test_patch_deep_merges_tables_and_replaces_other_values(tmp_path):
    configs = _patched_configs(
        tmp_path,
        'v = "base"\nkeep = 1\n[tool]\nmode = "a"\nlevel = 1\n',
        'v = "patched"\n".requests" = ["a"]\n[tool]\nmode = "b"\n',
    )
    assert configs == [
        (
            "job",
            {"v": "patched", "keep": 1, "tool": {"mode": "b", "level": 1}},
            ["a"],
        )
    ]


def test_patch_scalar_replaces_a_grid_and_a_grid_replaces_a_scalar(tmp_path):
    configs = _patched_configs(
        tmp_path,
        'v__grid = ["one", "two"]\nw = 1\n[t]\nu__grid = [1, 2]\n',
        'v = "only"\nw__grid = [1, 2]\n[t]\nu = 3\n',
    )
    assert [config for _, config, _ in configs] == [
        {"v": "only", "w": 1, "t": {"u": 3}},
        {"v": "only", "w": 2, "t": {"u": 3}},
    ]


def test_patches_apply_in_order_and_keep_table_grids(tmp_path):
    configs = _patched_configs(
        tmp_path,
        'v = "base"\n',
        'v = "first"\n[[setup__grid]]\nref = "hg38"\n[[setup__grid]]\nref = "mm10"\n',
        'v = "second"\n',
    )
    assert [config for _, config, _ in configs] == [
        {"v": "second", "setup": {"ref": "hg38"}},
        {"v": "second", "setup": {"ref": "mm10"}},
    ]


def test_config_settings_read_toml_values_and_fall_back_to_strings(tmp_path):
    job = tmp_path / "job.toml"
    job.write_text('v = "base"\n[sample]\nfastq__grid = ["a", "b"]\nref = "hg38"\n')
    settings = [
        "sample.fastq=/data/s7.fastq.gz",
        "threads=8",
        "do_sort=false",
        'name="true"',
        "sizes=[1, 2]",
        "v=a=b",
    ]
    (loaded,) = iter_job_configs(job, config_settings=settings)
    assert loaded.config == {
        "v": "a=b",
        "sample": {"fastq": "/data/s7.fastq.gz", "ref": "hg38"},
        "threads": 8,
        "do_sort": False,
        "name": "true",
        "sizes": [1, 2],
    }


def test_config_settings_apply_after_patches_and_can_grid(tmp_path):
    configs = _patched_configs(tmp_path, 'v = "base"\n', 'v = "patched"\n')
    assert [config for _, config, _ in configs] == [{"v": "patched"}]
    job = tmp_path / "job.toml"
    loaded = iter_job_configs(
        job, patches=[tmp_path / "patch0.toml"], config_settings=["v__grid=[1, 2]"]
    )
    assert [job_config.config for job_config in loaded] == [{"v": 1}, {"v": 2}]


@pytest.mark.parametrize(
    "setting", ["t={a = 1}", "t__grid=[{a = 1}, {a = 2}]", "t=[[1], [{a = 1}]]"]
)
def test_config_settings_reject_tables(job_toml, setting):
    with pytest.raises(
        ValueError, match="sets a table; tables belong in a --patch file"
    ):
        list(iter_job_configs(job_toml, config_settings=[setting]))


def test_config_settings_grid_over_lists(job_toml):
    loaded = iter_job_configs(
        job_toml, config_settings=['.requests__grid=[["a"], ["b"]]']
    )
    assert [job_config.request_labels for job_config in loaded] == [["a"], ["b"]]


@pytest.mark.parametrize("setting", ["novalue", "=1", "a..b=1"])
def test_malformed_config_settings_are_rejected(job_toml, setting):
    with pytest.raises(ValueError, match="--config expects KEY=VALUE"):
        list(iter_job_configs(job_toml, config_settings=[setting]))


def test_cli_config_sets_a_value_in_every_job(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"

    main(
        ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
        + ["--config", "v=changed", "--request", "a", str(job)]
    )

    a_path = _real_output(outdir, "a.txt")
    assert "changed" in (a_path.parent / ".rip" / "dependencies.toml").read_text()


_TABLE_JOB = (
    '".pipeline" = "pipe.py:factory"\n'
    'v = "base"\nthreads__grid = [1, 2]\n[sample]\nfastq = "a"\nref = "hg38"\n'
)


def _table_configs(tmp_path, table_name, table_text, *, job_text=_TABLE_JOB, **kwargs):
    job = tmp_path / "job.toml"
    job.write_text(job_text)
    table = tmp_path / table_name
    table.write_text(table_text)
    return list(iter_job_configs(job, config_table=table, short_names=True, **kwargs))


def test_config_table_makes_jobs_per_row_crossed_with_grids(tmp_path):
    configs = _table_configs(
        tmp_path,
        "samples.tsv",
        "sample.fastq\tv\tthreads\n/data/s1.fq\tone\t4\n/data/s2.fq\ttwo\t8\n",
        job_text=_TABLE_JOB.replace(
            "threads__grid = [1, 2]", 'threads = 1\nw__grid = ["x", "y"]'
        ),
    )
    assert [(c.label, c.config["sample"]["fastq"], c.config["v"]) for c in configs] == [
        ("job__row+1__x", "/data/s1.fq", "one"),
        ("job__row+1__y", "/data/s1.fq", "one"),
        ("job__row+2__x", "/data/s2.fq", "two"),
        ("job__row+2__y", "/data/s2.fq", "two"),
    ]
    assert configs[0].config["sample"]["ref"] == "hg38"


def test_config_table_id_column_names_rows_and_columns_replace_grids(tmp_path):
    configs = _table_configs(
        tmp_path,
        "samples.csv",
        'id,threads,.requests\nS1,4,"[""a""]"\nS2,8,"[""b""]"\n',
    )
    assert [(c.label, c.config["threads"], c.request_labels) for c in configs] == [
        ("job__S1", 4, ["a"]),
        ("job__S2", 8, ["b"]),
    ]
    assert "id" not in configs[0].config


def test_config_settings_apply_after_the_config_table(tmp_path):
    configs = _table_configs(
        tmp_path, "t.csv", "v\none\ntwo\n", config_settings=["v=fixed"]
    )
    assert {c.config["v"] for c in configs} == {"fixed"}


@pytest.mark.parametrize(
    ("table_name", "table_text", "message"),
    [
        ("t.csv", "sample.fasq\nx\n", r"not keys of the job: \['sample.fasq'\]"),
        ("t.csv", "new_key\nx\n", r"not keys of the job: \['new_key'\]"),
        ("t.csv", "v,threads\nx,\n", r"row 1 has empty cells in \['threads'\]"),
        ("t.csv", "v,threads\nx\n", "row 1 has 1 cells, expected 2"),
        ("t.csv", "v,v\nx,y\n", r"repeats columns \['v'\]"),
        ("t.csv", "v\n", "needs a header and at least one row"),
        ("t.xlsx", "v\nx\n", "must be a .csv or .tsv file"),
        ("t.csv", "sample\n{fastq = 1}\n", "sets a table"),
    ],
)
def test_config_table_errors(tmp_path, table_name, table_text, message):
    with pytest.raises(ValueError, match=message):
        _table_configs(tmp_path, table_name, table_text)


def test_cli_configtable_runs_one_job_per_row(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    table = tmp_path / "rows.tsv"
    table.write_text("id\tv\nfirst\tone\nsecond\ttwo\n")
    outdir = tmp_path / "out"

    main(
        ["--nodes-dir", str(outdir), "--results-dir", str(outdir)]
        + ["--configtable", str(table), str(job)]
    )

    assert (_newest_snapshot(outdir / "job__first") / "b" / "b.txt").exists()
    assert (_newest_snapshot(outdir / "job__second") / "b" / "b.txt").exists()


def test_missing_patch_file_is_reported(tmp_path, job_toml):
    with pytest.raises(FileNotFoundError, match="patch file not found"):
        list(iter_job_configs(job_toml, patches=[tmp_path / "missing.toml"]))


def test_cli_patch_supplies_requests_and_cli_request_beats_it(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    patch = tmp_path / "quick.toml"
    patch.write_text('".requests" = ["b"]\n')
    roots = [
        "--nodes-dir",
        str(tmp_path / "out"),
        "--results-dir",
        str(tmp_path / "out"),
    ]

    main([*roots, "--patch", str(patch), "--request", "a", str(job)])
    assert _built_files(tmp_path / "out", "a.txt")
    assert not _built_files(tmp_path / "out", "b.txt")

    main([*roots, "--patch", str(patch), str(job)])
    assert _built_files(tmp_path / "out", "b.txt")


def test_main_invalidate_inactive_label_does_not_request_it(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["a"]\n'
    )
    outdir = tmp_path / "out"

    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--invalidate",
            "b",
            str(job),
        ]
    )

    assert [p for p in outdir.rglob("a.txt") if not p.is_symlink()]
    assert not [p for p in outdir.rglob("b.txt") if not p.is_symlink()]


def test_main_invalidate_missing_label_errors(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    with pytest.raises(SystemExit, match="invalidation labels not found"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--invalidate",
                "missing",
                str(job),
            ]
        )


def test_main_reap_file_expands_invalidation_labels(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    reap = tmp_path / "reap.toml"
    reap.write_text('quick = ["b"]\n')
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    a_path = _real_output(outdir, "a.txt")
    b_path = _real_output(outdir, "b.txt")
    a_mtime = a_path.stat().st_mtime
    b_mtime = b_path.stat().st_mtime

    time.sleep(0.05)
    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--reap",
            "quick",
            "--reap-file",
            str(reap),
            str(job),
        ]
    )

    assert a_path.stat().st_mtime == a_mtime
    assert b_path.stat().st_mtime > b_mtime


def test_main_reap_missing_file_errors(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    with pytest.raises(SystemExit, match="reap file not found"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--reap",
                "quick",
                str(job),
            ]
        )


def test_main_reap_missing_group_errors(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    reap = tmp_path / "reap.toml"
    reap.write_text('other = ["a"]\n')
    with pytest.raises(SystemExit, match="not found"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--reap",
                "quick",
                "--reap-file",
                str(reap),
                str(job),
            ]
        )


def test_main_reap_invalid_group_errors(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    reap = tmp_path / "reap.toml"
    reap.write_text('quick = "a"\n')
    with pytest.raises(SystemExit, match="list of strings"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--reap",
                "quick",
                "--reap-file",
                str(reap),
                str(job),
            ]
        )


def test_main_validation_rejects_config_before_execution(tmp_path, factory_file):
    validator = tmp_path / "validator.py"
    validator.write_text(textwrap.dedent("""\
        def validate(cfg):
            if cfg["v"] != "ok":
                raise ValueError("v must be ok")
    """))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "bad"\n')
    outdir = tmp_path / "out"

    with pytest.raises(SystemExit, match="v must be ok"):
        main(
            [
                "--nodes-dir",
                str(outdir),
                "--results-dir",
                str(outdir),
                "--validation",
                f"{validator}:validate",
                str(job),
            ]
        )

    assert not list(outdir.rglob("a.txt"))


def test_main_validation_is_repeatable_and_ordered(tmp_path, factory_file):
    log = tmp_path / "validation.log"
    validator = tmp_path / "validator.py"
    validator.write_text(textwrap.dedent(f"""\
        from pathlib import Path
        LOG = Path({str(log)!r})
        def first(cfg):
            LOG.write_text(LOG.read_text() + "first\\n" if LOG.exists() else "first\\n")
        def second(cfg):
            LOG.write_text(LOG.read_text() + "second\\n")
    """))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            "--validation",
            f"{validator}:first",
            "--validation",
            f"{validator}:second",
            str(job),
        ]
    )

    assert log.read_text() == "first\nsecond\n"


def test_main_validation_sees_expanded_metadata_stripped_config(tmp_path, factory_file):
    log = tmp_path / "seen.txt"
    validator = tmp_path / "validator.py"
    validator.write_text(textwrap.dedent(f"""\
        from pathlib import Path
        LOG = Path({str(log)!r})
        def validate(cfg):
            assert ".pipeline" not in cfg
            assert ".requests" not in cfg
            assert "v__grid" not in cfg
            LOG.write_text(LOG.read_text() + cfg["v"] + "\\n" if LOG.exists() else cfg["v"] + "\\n")
    """))
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\n".requests" = ["a"]\nv__grid = ["one", "two"]\n'
    )

    main(
        [
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            "--validation",
            f"{validator}:validate",
            str(job),
        ]
    )

    assert log.read_text().splitlines() == ["one", "two"]


def test_main_validation_bad_spec_errors(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match="validation spec must be"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--validation",
                "validator.py",
                str(job),
            ]
        )


def test_main_validation_missing_function_errors(tmp_path, factory_file):
    validator = tmp_path / "validator.py"
    validator.write_text("def validate(cfg):\n    pass\n")
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match="validation function 'missing' not found"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--validation",
                f"{validator}:missing",
                str(job),
            ]
        )


def test_iter_job_configs_python_api_yields_expanded_configs_without_validation(
    tmp_path, factory_file
):
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv__grid = ["good", "bad"]\n'
    )

    jobs = list(iter_job_configs(job))

    assert [j.config["v"] for j in jobs] == ["good", "bad"]


def test_iter_job_configs_extends_one_table_into_multiple_configs(tmp_path):
    """Two stage configs may inherit one shared table without sharing a Node.

    Config inheritance happens while loading the job TOML, so factories receive
    two complete dictionaries that they can serialize into independently
    fingerprinted config-file Nodes.
    """
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[common]\n"
        'shared = "value"\n'
        "[first]\n"
        '".extends" = "common"\n'
        'specific = "first"\n'
        "[second]\n"
        '".extends" = "common"\n'
        'specific = "second"\n'
    )

    (loaded,) = iter_job_configs(job)

    assert loaded.config["first"] == {"shared": "value", "specific": "first"}
    assert loaded.config["second"] == {"shared": "value", "specific": "second"}


def test_iter_job_configs_extends_deep_merges_with_child_overrides(tmp_path):
    """Inherited nested tables are preserved while child values take precedence."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[base]\n"
        'value = "base"\n'
        "[base.nested]\n"
        'shared = "base"\n'
        'replaced = "base"\n'
        "[child]\n"
        '".extends" = "base"\n'
        'value = "child"\n'
        "[child.nested]\n"
        'replaced = "child"\n'
        'specific = "child"\n'
    )

    (loaded,) = iter_job_configs(job)

    assert loaded.config["child"] == {
        "value": "child",
        "nested": {
            "shared": "base",
            "replaced": "child",
            "specific": "child",
        },
    }


def test_iter_job_configs_extends_accepts_absolute_dotted_table_paths(tmp_path):
    """A nested base table can be named by its absolute dotted config path."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[defaults.common]\n"
        'shared = "value"\n'
        "[stage]\n"
        '".extends" = "defaults.common"\n'
        'specific = "stage"\n'
    )

    (loaded,) = iter_job_configs(job)

    assert loaded.config["stage"] == {"shared": "value", "specific": "stage"}


def test_iter_job_configs_extends_supports_inheritance_chains(tmp_path):
    """A table may extend another inherited table without leaking metadata."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[base]\n"
        "first = 1\n"
        "[middle]\n"
        '".extends" = "base"\n'
        "second = 2\n"
        "[leaf]\n"
        '".extends" = "middle"\n'
        "third = 3\n"
    )

    (loaded,) = iter_job_configs(job)

    assert loaded.config["middle"] == {"first": 1, "second": 2}
    assert loaded.config["leaf"] == {
        "first": 1,
        "second": 2,
        "third": 3,
    }


def test_iter_job_configs_extends_rejects_missing_base_table(tmp_path):
    """A misspelled base path fails with the extending table named in the error."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text("[stage]\n" '".extends" = "missing"\n')

    with pytest.raises(
        ValueError, match="config table 'stage' extends missing table 'missing'"
    ):
        list(iter_job_configs(job))


def test_iter_job_configs_extends_rejects_inheritance_cycles(tmp_path):
    """Inheritance cycles fail explicitly instead of recursing until overflow."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[first]\n" '".extends" = "second"\n' "[second]\n" '".extends" = "first"\n'
    )

    with pytest.raises(
        ValueError,
        match="config table inheritance cycle: first -> second -> first",
    ):
        list(iter_job_configs(job))


def test_iter_job_configs_extends_requires_a_dotted_path_string(tmp_path):
    """The inheritance directive rejects non-string values with a clear error."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text("[base]\n" "value = 1\n" "[stage]\n" '".extends" = 3\n')

    with pytest.raises(
        ValueError, match="config table 'stage' .extends must be a dotted path string"
    ):
        list(iter_job_configs(job))


def test_iter_job_configs_extends_rejects_non_table_target(tmp_path):
    """An inheritance path must identify a table rather than a scalar value."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text("base = 1\n" "[stage]\n" '".extends" = "base"\n')

    with pytest.raises(
        ValueError, match="config table 'stage' extends non-table 'base'"
    ):
        list(iter_job_configs(job))


def test_iter_job_configs_resolves_extends_after_grid_expansion(tmp_path):
    """A variant-specific grid leaves an inherited independent config unchanged."""
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        "[common]\n"
        'shared = "value"\n'
        "[independent]\n"
        '".extends" = "common"\n'
        'stage = "independent"\n'
        "[variant]\n"
        '".extends" = "common"\n'
        'method__grid = ["first", "second"]\n'
    )

    loaded = list(iter_job_configs(job))

    assert len(loaded) == 2
    assert [item.config["independent"] for item in loaded] == [
        {"shared": "value", "stage": "independent"},
        {"shared": "value", "stage": "independent"},
    ]
    assert [item.config["variant"]["method"] for item in loaded] == [
        "first",
        "second",
    ]


def test_python_api_callers_validate_expanded_configs_in_their_own_loop(
    tmp_path, factory_file
):
    from necroflow.config import iter_job_configs

    seen = []

    def validate(cfg):
        seen.append(cfg["v"])
        if cfg["v"] == "bad":
            raise ValueError("bad value")

    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv__grid = ["good", "bad"]\n'
    )

    with pytest.raises(ValueError, match="bad value"):
        for job_config in iter_job_configs(job):
            validate(job_config.config)

    assert seen == ["good", "bad"]


def test_main_runs_pipeline_with_default_nodes_and_results_dirs(
    tmp_path, factory_file, monkeypatch
):
    """main() defaults hashed outputs to nodes/ and job links to results/."""
    monkeypatch.chdir(tmp_path)
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main([str(job)])

    assert any((tmp_path / "nodes").rglob("a.txt"))
    assert any((tmp_path / "nodes").rglob("b.txt"))
    assert (_newest_snapshot(tmp_path / "results" / "job") / "manifest.toml").exists()
    assert not any((_newest_snapshot(tmp_path / "results" / "job")).rglob("a.txt"))
    result = _newest_snapshot(tmp_path / "results" / "job") / "b" / "b.txt"
    assert result.is_file() and not result.is_symlink()


def test_main_accepts_fifo_scheduler(tmp_path, job_toml):
    outdir = tmp_path / "out"

    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--scheduler",
            "fifo",
            str(job_toml),
        ]
    )

    assert _real_output(outdir, "b.txt").exists()


def test_main_loads_custom_scheduler(tmp_path, job_toml):
    scheduler = tmp_path / "schedulers.py"
    scheduler.write_text(
        "def choose(ready, remaining, available_resources):\n"
        '    assert available_resources["threads"] >= 0\n'
        "    return ready\n"
    )
    outdir = tmp_path / "out"

    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--scheduler",
            f"{scheduler}:choose",
            str(job_toml),
        ]
    )

    assert _real_output(outdir, "b.txt").exists()


def test_main_rejects_unknown_scheduler(tmp_path, job_toml):
    with pytest.raises(SystemExit, match="--scheduler must be"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                "--scheduler",
                "unknown",
                str(job_toml),
            ]
        )


def test_main_runs_pipeline_with_split_nodes_and_results_dirs(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes-root"
    results_dir = tmp_path / "results-root"

    main(["--nodes-dir", str(nodes_dir), "--results-dir", str(results_dir), str(job)])

    assert _real_output(nodes_dir, "a.txt").exists()
    real_b = _real_output(nodes_dir, "b.txt")
    assert not list((_newest_snapshot(results_dir / "job")).rglob("a.txt"))
    result = _newest_snapshot(results_dir / "job") / "b" / "b.txt"
    assert result.is_file() and not result.is_symlink()
    assert result.read_bytes() == real_b.read_bytes()


def test_main_materializes_results_while_node_store_is_locked(
    tmp_path, job_toml, monkeypatch
):
    nodes_dir = tmp_path / "nodes"

    def assert_locked(results_dir, combos, **_hashing):
        lock_path = nodes_dir / ".rip" / "necroflow.lock"
        with lock_path.open("a") as handle:
            with pytest.raises(BlockingIOError):
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

    monkeypatch.setattr(cli_core, "_materialize_results", assert_locked)
    # Nothing was published, so there is no snapshot to hold a summary.
    monkeypatch.setattr(cli_core, "_write_execution_summaries", lambda *a, **k: None)
    monkeypatch.setattr(cli_core, "_write_job_tomls", lambda *a, **k: None)

    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(tmp_path / "results"),
            str(job_toml),
        ]
    )


def test_main_nodes_and_results_may_share_a_root(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"

    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])

    assert any(outdir.rglob("a.txt"))
    assert (_newest_snapshot(outdir / "job") / "manifest.toml").exists()


def test_main_request_limits_execution(tmp_path, factory_file):
    """.requests = ['a'] should only run the requested node and its ancestors."""
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["a"]\n'
    )
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    assert list(outdir.rglob("a.txt"))
    assert not list(outdir.rglob("b.txt"))


def test_main_path_request_creates_nested_result_and_manifest(
    tmp_path, path_factory_file, capsys
):
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{path_factory_file}:factory"\n'
        '".requests" = ["dataset/config"]\n'
        'v = "hello"\n'
    )
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"

    main(
        [
            "outputs",
            "--json",
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )
    requested = _json_stdout(capsys)["jobs"][0]["requested"]
    assert requested[0]["label"] == "dataset/config"
    assert requested[0]["result_path"].endswith("/dataset/config/b.txt")

    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )

    result = _newest_snapshot(results_dir / "job") / "dataset" / "config" / "b.txt"
    assert result.is_file() and not result.is_symlink()
    assert result.read_bytes() == _real_output(nodes_dir, "b.txt").read_bytes()
    manifest = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "manifest.toml").read_text()
    )
    assert manifest["outputs"]["dataset/config"]["path"] == "dataset/config/b.txt"

    output = _real_output(nodes_dir, "b.txt")
    mtime = output.stat().st_mtime
    time.sleep(0.05)
    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            "--invalidate",
            "dataset/config",
            str(job),
        ]
    )
    assert output.stat().st_mtime > mtime

    capsys.readouterr()
    main(
        [
            "explain",
            "--json",
            "--node",
            "dataset/config",
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )
    payload = _json_stdout(capsys)
    assert [
        output["label"] for call in payload["calls"] for output in call["outputs"]
    ] == ["dataset/config"]


@pytest.mark.parametrize(
    "requests",
    [
        '"a"',
        '[["a"]]',
        '["a", 1]',
    ],
)
def test_job_requests_must_be_a_list_of_strings(tmp_path, factory_file, requests):
    from necroflow.config import iter_job_configs

    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\n'
        f'".requests" = {requests}\n'
        'v = "hello"\n'
    )

    with pytest.raises(ValueError, match="list of strings"):
        list(iter_job_configs(job))


def test_run_preflights_result_paths_before_execution(
    tmp_path, factory_file, monkeypatch
):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    def reject(_path):
        raise ValueError("simulated NAME_MAX failure")

    def unexpected_run(*_args, **_kwargs):
        pytest.fail("DAG.run was called before result-path preflight")

    monkeypatch.setattr(cli_core, "_check_path_limits", reject)
    monkeypatch.setattr(DAG, "run", unexpected_run)

    with pytest.raises(SystemExit, match="Pipeline label 'b' is invalid.*NAME_MAX"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )


def test_link_creation_defensively_validates_result_paths(tmp_path, monkeypatch):
    P, _outdir = _make_pipeline_with_outputs(tmp_path / "nodes")
    results_dir = tmp_path / "results"

    def reject(_path):
        raise ValueError("simulated PATH_MAX failure")

    monkeypatch.setattr(cli_core, "_check_path_limits", reject)

    with pytest.raises(ValueError, match="Pipeline label 'log' is invalid"):
        _materialize_results(results_dir, [("run1", P, _resolve_request(P, None))])
    assert not results_dir.exists()


def test_main_dry_run_no_outputs(tmp_path, factory_file):
    """--dry-run must not create any output files."""
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"
    main(
        [
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            "--dry-run",
            str(job),
        ]
    )
    assert not list(outdir.rglob("a.txt"))


def test_main_grid_expansion(tmp_path, factory_file):
    """__grid in job TOML expands into multiple pipeline runs."""
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv__grid = ["hello", "world"]\n'
    )
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    # two distinct hash dirs (different v → different hash) — ignore symlink copies
    a_real = [p for p in outdir.rglob("a.txt") if not p.is_symlink()]
    assert len(a_real) == 2


def test_main_grid_expansion_uses_short_names_by_default(tmp_path, factory_file):
    """Job result labels default to short form; --long-names restores the full form."""
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv__grid = ["hello", "world"]\n'
    )

    short_dir = tmp_path / "short"
    main(["--nodes-dir", str(short_dir), "--results-dir", str(short_dir), str(job)])
    assert (short_dir / "job__hello").is_dir()
    assert (short_dir / "job__world").is_dir()

    long_dir = tmp_path / "long"
    main(
        [
            "--nodes-dir",
            str(long_dir),
            "--results-dir",
            str(long_dir),
            "--long-names",
            str(job),
        ]
    )
    assert (long_dir / "job__v+hello").is_dir()
    assert (long_dir / "job__v+world").is_dir()


def test_main_rejects_duplicate_job_names_before_execution(tmp_path, factory_file):
    """Jobs with the same filename stem must not overwrite each other's results."""
    jobs = []
    for name in ("first", "second"):
        directory = tmp_path / name
        directory.mkdir()
        job = directory / "job.toml"
        job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "{name}"\n')
        jobs.append(job)
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"

    with pytest.raises(SystemExit, match="duplicate job name 'job'") as caught:
        main(
            [
                "--nodes-dir",
                str(nodes_dir),
                "--results-dir",
                str(results_dir),
                *map(str, jobs),
            ]
        )

    message = str(caught.value)
    assert all(str(job) in message for job in jobs)
    assert "Rename one job TOML file" in message
    assert not nodes_dir.exists()
    assert not results_dir.exists()


def test_main_rejects_colliding_grid_names_before_execution(tmp_path, factory_file):
    """Different grid values must not silently share a sanitized result name."""
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv__grid = ["x/", "x:"]\n')
    outdir = tmp_path / "out"

    with pytest.raises(SystemExit, match="duplicate job name 'job__x_'") as caught:
        main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])

    message = str(caught.value)
    assert str(job) in message
    assert "configuration 1" in message and "configuration 2" in message
    assert "Change grid values or .label markers" in message
    assert not outdir.exists()


def test_main_missing_pipeline_key_errors(tmp_path):
    """A job TOML without a '.pipeline' key must raise SystemExit."""
    job = tmp_path / "job.toml"
    job.write_text('v = "hello"\n')
    with pytest.raises(SystemExit):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )


def test_main_bad_request_label_errors(tmp_path, factory_file):
    """A .requests entry that does not match a Pipeline label must fail."""
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["nonexistent"]\n'
    )
    with pytest.raises(SystemExit):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )


def test_narrow_request_combo_excludes_prior_outputs(tmp_path, factory_file):
    """Combo dir must not link b.txt when it exists from a prior run but isn't requested.

    Guards the regression where _materialize_results iterated all pipeline nodes
    instead of only requested nodes, leaking outputs from earlier broader runs.
    """
    outdir = tmp_path / "out"

    # full run — produces both a.txt and b.txt in the hash tree
    job_full = tmp_path / "job_full.toml"
    job_full.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job_full)])
    assert any(p for p in outdir.rglob("b.txt") if not p.is_symlink())

    # narrow run — only request a; b.txt still exists in hash tree
    job_narrow = tmp_path / "job_narrow.toml"
    job_narrow.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["a"]\n'
    )
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job_narrow)])

    combo_dir = _newest_snapshot(outdir / "job_narrow")
    assert any(combo_dir.rglob("a.txt"))  # requested output symlinked
    assert not any(combo_dir.rglob("b.txt"))  # unrequested output excluded


# ── multiple combos ───────────────────────────────────────────────────────────


def test_multiple_combos(tmp_path):
    P1 = Pipeline(DAG(tmp_path))
    P1.out = R_step1(P1, v="alpha")
    for n in P1.nodes:
        n.path.parent.mkdir(parents=True, exist_ok=True)
        n.path.touch()

    P2 = Pipeline(DAG(tmp_path))
    P2.out = R_step1(P2, v="beta")
    for n in P2.nodes:
        n.path.parent.mkdir(parents=True, exist_ok=True)
        n.path.touch()

    P1.finish()
    P2.finish()
    combos = [
        ("combo_alpha", P1, _resolve_request(P1, None)),
        ("combo_beta", P2, _resolve_request(P2, None)),
    ]
    _materialize_results(tmp_path, combos)
    assert (tmp_path / "combo_alpha").is_dir()
    assert (tmp_path / "combo_beta").is_dir()


# -- CLI subcommands and canonical template -----------------------------------


def test_init_creates_canonical_template(tmp_path):
    dest = tmp_path / "workflow"

    main(["init", str(dest)])

    assert (dest / "pipeline.py").exists()
    assert (dest / "job.toml").exists()
    assert (dest / "schema.py").exists()


def test_init_refuses_non_empty_directory_without_force(tmp_path):
    dest = tmp_path / "workflow"
    dest.mkdir()
    (dest / "existing.txt").write_text("keep")

    with pytest.raises(SystemExit, match="not empty"):
        main(["init", str(dest)])


def test_init_force_allows_existing_directory(tmp_path):
    dest = tmp_path / "workflow"
    dest.mkdir()
    (dest / "existing.txt").write_text("keep")

    main(["init", str(dest), "--force"])

    assert (dest / "pipeline.py").exists()
    assert (dest / "existing.txt").read_text() == "keep"


def test_canonical_template_runs(tmp_path, monkeypatch):
    dest = tmp_path / "workflow"
    main(["init", str(dest)])
    monkeypatch.chdir(dest)

    main(
        [
            "--nodes-dir",
            "nodes",
            "--results-dir",
            "results",
            "--validation",
            "schema.py:validate",
            "job.toml",
        ]
    )

    manifest = _newest_snapshot(dest / "results" / "job") / "manifest.toml"
    assert manifest.exists()
    assert "summary" in manifest.read_text()


def test_graph_subcommand_prints_dag_without_outputs(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "graph",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    captured = capsys.readouterr().out
    assert "make_a" in captured
    assert "make_b" in captured
    assert not list((tmp_path / "out").rglob("a.txt"))


def test_outputs_subcommand_lists_requested_paths_without_execution(
    tmp_path, factory_file, capsys
):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "outputs",
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )

    captured = capsys.readouterr().out
    assert "[job]" in captured
    assert "b\tnode=" in captured
    assert f"result={tmp_path / 'results' / 'job' / '<datetime>'}" in captured
    assert not list((tmp_path / "nodes").rglob("a.txt"))


def test_provenance_subcommand_prints_metadata(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )
    output = _real_output(nodes_dir, "b.txt")

    main(["provenance", str(output)])

    captured = capsys.readouterr().out
    assert "rule = make_b" in captured
    assert "v = 'hello'" in captured


def test_provenance_reports_the_stored_identity(tmp_path, factory_file, capsys):
    """provenance must surface the stored location and hash, matching the path.

    Tie output to metadata and path so schema changes cannot silently leave
    either value empty.
    """
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    main(
        ["--nodes-dir", str(nodes_dir), "--results-dir", str(tmp_path / "r"), str(job)]
    )
    output = _real_output(nodes_dir, "b.txt")
    _rule, provenance_hash, _filename = output.relative_to(nodes_dir).parts
    metadata = tomlkit.parse((output.parent / ".rip" / "dependencies.toml").read_text())
    location = metadata["identity"]["location"]

    main(["provenance", str(output)])

    captured = capsys.readouterr().out
    assert f"location = {location}" in captured
    assert f"provenance_hash = {provenance_hash}" in captured


def test_outputs_shellpath_matches_run_shellpath_paths(tmp_path, factory_file, capsys):
    shell = shutil.which("sh") or "/bin/sh"
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"

    main(
        [
            "outputs",
            "--shellpath",
            shell,
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )
    predicted = capsys.readouterr().out
    predicted_node = next(
        part.removeprefix("node=")
        for part in predicted.split()
        if part.startswith("node=")
    )

    main(
        [
            "--shellpath",
            shell,
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )

    assert Path(predicted_node).exists()


def test_provenance_prints_explicit_shellpath(tmp_path, factory_file, capsys):
    shell = str(Path(shutil.which("sh") or "/bin/sh").resolve())
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    main(
        [
            "--shellpath",
            shell,
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )
    output = _real_output(nodes_dir, "b.txt")

    main(["provenance", str(output)])

    captured = capsys.readouterr().out
    assert "[execution]" in captured
    assert f"shellpath = {shell!r}" in captured


def test_cli_invalid_shellpath_errors_cleanly(tmp_path, factory_file):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match="shellpath does not exist"):
        main(["--shellpath", str(tmp_path / "missing-shell"), str(job)])


def test_snapshot_job_toml_reruns_the_same_job(tmp_path, factory_file):
    """Each snapshot keeps its job's final config, named after the job."""
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv__grid = ["hello", "bye"]\n'
    )
    results_dir = tmp_path / "results"
    roots = ["--nodes-dir", str(tmp_path / "nodes"), "--results-dir", str(results_dir)]

    main([*roots, "--request", "b", "--config", "x=1", str(job)])

    assert sorted(p.name for p in results_dir.iterdir()) == ["job__bye", "job__hello"]
    snapshot = _newest_snapshot(results_dir / "job__hello")
    copy = snapshot / "job__hello.toml"
    assert tomlkit.parse(copy.read_text()).unwrap() == {
        ".pipeline": f"{factory_file}:factory",
        ".requests": ["b"],
        "v": "hello",
        "x": 1,
    }

    main([*roots, str(copy)])

    assert sorted(p.name for p in results_dir.iterdir()) == ["job__bye", "job__hello"]
    assert _newest_snapshot(results_dir / "job__hello") == snapshot
    assert _snapshots(results_dir / "job__hello") == [snapshot.name]
    assert tomlkit.parse(copy.read_text())["v"] == "hello"


@pytest.mark.parametrize("name", ["manifest", "execution"])
def test_job_names_of_snapshot_files_are_reserved(tmp_path, factory_file, name):
    job = tmp_path / f"{name}.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match=f"job name '{name}' is reserved"):
        main(["--results-dir", str(tmp_path / "results"), str(job)])


def test_main_writes_execution_summary_for_requested_ancestors(tmp_path, factory_file):
    """Execution summaries describe timed rule calls, not their output Nodes."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"

    main(["--nodes-dir", str(nodes_dir), "--results-dir", str(results_dir), str(job)])

    summary = _newest_snapshot(results_dir / "job") / "execution.toml"
    assert summary.exists()
    doc = tomlkit.parse(summary.read_text())
    rules = {rule["name"]: rule for rule in doc["rules"]}
    assert set(rules) == {"make_a", "make_b"}
    assert rules["make_a"]["cached"] is False
    assert rules["make_b"]["cached"] is False
    assert rules["make_a"]["duration_seconds"] >= 0
    assert rules["make_a"]["output_size_bytes"] == 0
    assert rules["make_a"]["output_size_human"] == "0 B"
    assert rules["make_a"]["outputs"][0]["labels"] == ["a"]
    assert doc["cumulative_duration_seconds"] == pytest.approx(
        sum(rule["duration_seconds"] for rule in rules.values())
    )


def test_main_reporter_receives_written_summary_for_each_job(tmp_path, factory_file):
    """A reporter sees each completed job's plain summary after its file exists."""
    import json

    jobs = []
    for label in ("first", "second"):
        job = tmp_path / f"{label}.toml"
        job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "{label}"\n')
        jobs.append(job)
    results_dir = tmp_path / "results"
    recorded = tmp_path / "reported.jsonl"
    reporter = tmp_path / "reporter.py"
    reporter.write_text(
        "import json\n"
        "from pathlib import Path\n"
        f"RESULTS = Path({str(results_dir)!r})\n"
        f"RECORDED = Path({str(recorded)!r})\n"
        "def report(label, summary):\n"
        "    assert list((RESULTS / label).glob('*/execution.toml'))\n"
        "    assert list((RESULTS / label).glob('*/manifest.toml'))\n"
        "    assert isinstance(summary, dict)\n"
        "    with RECORDED.open('a') as out:\n"
        "        out.write(json.dumps({'label': label, 'summary': summary}) + '\\n')\n"
    )

    args = [
        "--nodes-dir",
        str(tmp_path / "nodes"),
        "--results-dir",
        str(results_dir),
        "--reporter",
        f"{reporter}:report",
        *(str(job) for job in jobs),
    ]
    main(args)
    entries = [json.loads(line) for line in recorded.read_text().splitlines()]
    assert [entry["label"] for entry in entries] == ["first", "second"]
    for entry in entries:
        persisted = tomlkit.parse(
            (
                _newest_snapshot(results_dir / entry["label"]) / "execution.toml"
            ).read_text()
        ).unwrap()
        assert entry["summary"] == persisted
        assert {rule["name"] for rule in entry["summary"]["rules"]} == {
            "make_a",
            "make_b",
        }

    main(args)
    cached = [json.loads(line) for line in recorded.read_text().splitlines()][2:]
    assert len(cached) == 2
    assert all(rule["cached"] for entry in cached for rule in entry["summary"]["rules"])


def test_main_rejects_invalid_reporter_before_execution(tmp_path, factory_file):
    """Invalid reporter specs fail before the pipeline changes the node store."""
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match="--reporter must be path.py:function"):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "nodes"),
                "--reporter",
                "missing",
                str(job),
            ]
        )
    assert not (tmp_path / "nodes").exists()


def test_terminal_reporter_example_prints_summary(tmp_path, factory_file, capsys):
    """The shipped reporter example runs through the public CLI option."""
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    reporter = Path(__file__).resolve().parents[1] / "examples" / "terminal_reporter.py"

    main(
        [
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(tmp_path / "results"),
            "--reporter",
            f"{reporter}:report",
            str(job),
        ]
    )

    printed = capsys.readouterr().out
    assert "job\n" in printed
    assert "make_a" in printed
    assert "make_b" in printed
    assert "Invocation:" in printed


def test_main_execution_summary_counts_cooutput_rule_once(tmp_path):
    """Co-output Nodes share one execution and must not duplicate its runtime."""

    factory = tmp_path / "pipe.py"
    factory.write_text(textwrap.dedent("""\
from necroflow import Node
from necroflow.rules import Inputs, Outputs, Command
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
make_pair = Command._create(
    "make_pair", Inputs(v=str), Outputs(a=A, b=B), "touch {a} {b}"
)
def factory(P, cfg):
    P.a, P.b = make_pair(P, v=cfg["v"])
"""))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nv = "hello"\n')
    results_dir = tmp_path / "results"

    main(
        [
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(results_dir),
            str(job),
        ]
    )

    doc = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "execution.toml").read_text()
    )
    assert len(doc["rules"]) == 1
    rule = doc["rules"][0]
    assert rule["name"] == "make_pair"
    assert {output["name"] for output in rule["outputs"]} == {"a", "b"}
    assert doc["cumulative_duration_seconds"] == pytest.approx(rule["duration_seconds"])


def test_main_execution_summary_counts_parallel_command_time_once(tmp_path):
    """Command wall time counts overlapping calls once; the cumulative sum does not.

    Two independent one-second calls running side by side take about one
    second of wall time but two seconds of summed command time. Reporting
    only the sum would make parallel runs look twice as slow as they were.
    """
    factory = tmp_path / "pipe.py"
    factory.write_text(textwrap.dedent("""\

from necroflow import shell
from necroflow import Node, command, outputs
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
@command
def make_a(v: str):
    a = outputs(A)
    shell("sleep 1; touch {a}")
    return a
@command
def make_b(v: str):
    b = outputs(B)
    shell("sleep 1; touch {b}")
    return b
def factory(P, cfg):
    P.a = make_a(P, v=cfg["v"])
    P.b = make_b(P, v=cfg["v"])
"""))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nv = "hello"\n')
    results_dir = tmp_path / "results"

    main(
        [
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(results_dir),
            "-c2",
            str(job),
        ]
    )

    doc = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "execution.toml").read_text()
    )
    durations = [rule["duration_seconds"] for rule in doc["rules"]]
    assert doc["cumulative_duration_seconds"] == pytest.approx(sum(durations))
    assert doc["cumulative_duration_seconds"] >= 2
    assert max(durations) <= doc["command_wall_seconds"] < 1.5
    assert doc["invocation"]["wall_seconds"] >= doc["command_wall_seconds"]


def test_main_execution_summary_reports_hash_time_apart_from_commands(
    tmp_path, factory_file
):
    """Invocation hash time counts every hash; command durations exclude it.

    Hashing outputs and results costs real time on large data, so it is
    reported on its own rather than hidden inside rule durations.
    """
    hash_log = tmp_path / "hashes.log"
    plugin = tmp_path / "slow_hasher.py"
    plugin.write_text(textwrap.dedent(f"""\
        import hashlib, time
        from pathlib import Path
        class SlowHasher:
            name = "slow"
            def hash_path(self, path, threads):
                with open({str(hash_log)!r}, "a") as log:
                    log.write("hash\\n")
                time.sleep(0.3)
                return hashlib.sha256(Path(path).read_bytes()).hexdigest()
    """))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    results_dir = tmp_path / "results"

    main(
        [
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(results_dir),
            "--hasher",
            f"{plugin}:SlowHasher",
            str(job),
        ]
    )

    doc = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "execution.toml").read_text()
    )
    hashes = len(hash_log.read_text().splitlines())
    hash_seconds = doc["invocation"]["hash_seconds"]
    assert hashes >= 3  # make_a and make_b outputs, plus the result manifest
    assert 0.3 * hashes <= hash_seconds < 0.3 * hashes + 0.5
    assert doc["invocation"]["wall_seconds"] >= hash_seconds
    assert all(rule["duration_seconds"] < 0.3 for rule in doc["rules"])


def test_main_execution_summary_survives_autocleaned_intermediate(
    tmp_path, factory_file
):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"

    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(results_dir),
            "--autoclean",
            str(job),
        ]
    )

    doc = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "execution.toml").read_text()
    )
    rules = {rule["name"]: rule for rule in doc["rules"]}
    assert set(rules) == {"make_a", "make_b"}
    assert not Path(rules["make_a"]["outputs"][0]["path"]).exists()
    assert Path(rules["make_b"]["outputs"][0]["path"]).exists()


def test_main_keep_going_failure_writes_execution_summary(tmp_path):
    """Failed calls stay in the execution report but never publish partial files."""
    factory = tmp_path / "pipe.py"
    factory.write_text(textwrap.dedent("""\

from necroflow import shell
from necroflow import Pipeline, Node, command, outputs
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
@command
def fail_a(v: str):
    a = outputs(A)
    shell("touch {a}; exit 1")
    return a
@command
def make_b(v: str):
    b = outputs(B)
    shell("touch {b}")
    return b
def factory(P, cfg):
    P.a = fail_a(P, v=cfg["v"])
    P.b = make_b(P, v=cfg["v"])
"""))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nv = "hello"\n')
    results_dir = tmp_path / "results"

    with pytest.raises(ExceptionGroup):
        main(
            [
                "--nodes-dir",
                str(tmp_path / "nodes"),
                "--results-dir",
                str(results_dir),
                "--keep-going",
                str(job),
            ]
        )

    doc = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "execution.toml").read_text()
    )
    rules = {rule["name"]: rule for rule in doc["rules"]}
    assert rules["fail_a"]["state"] == "failed"
    assert rules["fail_a"]["exit_code"] == 1
    assert rules["make_b"]["state"] == "up_to_date"
    assert rules["make_b"]["cached"] is False
    assert not (_newest_snapshot(results_dir / "job") / "a/a.txt").exists()
    assert (_newest_snapshot(results_dir / "job") / "b/b.txt").exists()
    manifest = tomlkit.parse(
        (_newest_snapshot(results_dir / "job") / "manifest.toml").read_text()
    )
    assert set(manifest["outputs"]) == {"b"}


def test_main_keep_going_removes_failed_and_blocked_prior_results(tmp_path):
    """A failed rerun removes old visible results for failed and blocked calls.

    Partial failed outputs and old blocked outputs can both exist in the node
    store. Only successful calls and cache hits from this run may be published.
    """
    factory = tmp_path / "pipe.py"
    factory.write_text(textwrap.dedent("""\
        from necroflow import Node, command, outputs, shell
        class Text(Node): filename = "out.txt"
        @command
        def source(marker: str):
            out = outputs(Text)
            shell("if test -e {marker}; then printf partial > {out}; exit 1; fi; printf source > {out}")
            return out
        @command
        def consume(src: Text):
            out = outputs(Text)
            shell("cat {src} > {out}")
            return out
        @command
        def write(value: str):
            out = outputs(Text)
            shell("printf %s {value} > {out}")
            return out
        def factory(P, cfg):
            P.failed = source(P, marker=cfg["marker"])
            P.blocked = consume(P, P.failed)
            P.cached = write(P, value="cached")
            P.fresh = write(P, value="fresh")
    """))
    marker = tmp_path / "fail"
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory}:factory"\n'
        '".requests" = ["failed", "blocked", "cached", "fresh"]\n'
        f'marker = "{marker}"\n'
    )
    nodes_dir = tmp_path / "nodes"
    results_dir = tmp_path / "results"
    options = ["--nodes-dir", str(nodes_dir), "--results-dir", str(results_dir), "-c1"]
    main([*options, str(job)])
    combo_dir = _newest_snapshot(results_dir / "job")
    assert (combo_dir / "failed/out.txt").exists()
    assert (combo_dir / "blocked/out.txt").exists()

    marker.touch()
    with pytest.raises(ExceptionGroup):
        main(
            [
                *options,
                "--keep-going",
                "--invalidate",
                "failed",
                "--invalidate",
                "fresh",
                str(job),
            ]
        )

    assert _real_output(nodes_dir / "source", "out.txt").read_text() == "partial"
    assert _real_output(nodes_dir / "consume", "out.txt").read_text() == "source"
    combo_dir = _newest_snapshot(results_dir / "job")
    assert not (combo_dir / "failed/out.txt").exists()
    assert not (combo_dir / "blocked/out.txt").exists()
    assert (combo_dir / "cached/out.txt").read_text() == "cached"
    assert (combo_dir / "fresh/out.txt").read_text() == "fresh"
    manifest = tomlkit.parse((combo_dir / "manifest.toml").read_text())
    assert set(manifest["outputs"]) == {"cached", "fresh"}
    summary = tomlkit.parse((combo_dir / "execution.toml").read_text())
    assert [
        event["cached"] for event in summary["rules"] if event["name"] == "write"
    ] == [True, False]


# -- Agent-oriented JSON, doctor, and explain -------------------------------


def _json_stdout(capsys):
    import json

    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("command", ["outputs", "graph", "explain"])
@pytest.mark.parametrize("root_kind", ["default", "relative", "absolute", "symlink"])
def test_json_node_paths_are_relative_to_store(
    tmp_path, factory_file, capsys, monkeypatch, command, root_kind
):
    """JSON node paths remain canonical relative keys for every root spelling."""
    monkeypatch.chdir(tmp_path)
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    if root_kind == "default":
        flags = []
    elif root_kind == "relative":
        flags = ["--nodes-dir", "nodes"]
    elif root_kind == "absolute":
        flags = ["--nodes-dir", str(nodes_dir)]
    else:
        nodes_dir.mkdir()
        alias = tmp_path / "alias"
        alias.symlink_to(nodes_dir, target_is_directory=True)
        flags = ["--nodes-dir", str(alias)]

    main([command, "--json", *flags, str(job)])

    payload = _json_stdout(capsys)
    if command == "outputs":
        rows = payload["jobs"][0]["requested"]
        path_field, relative_field, key_field = (
            "node_path",
            "node_relative_path",
            "node_key",
        )
    else:
        rows = (
            payload["nodes"]
            if command == "graph"
            else [node for call in payload["calls"] for node in call["outputs"]]
        )
        path_field, relative_field, key_field = "path", "relative_path", "key"
    assert rows
    for row in rows:
        relative = Path(row[relative_field])
        assert not relative.is_absolute()
        assert row[relative_field] == row[key_field]
        assert nodes_dir / relative == Path(row[path_field])
        assert not Path(row[path_field]).exists()


def test_outputs_json_lists_requested_paths(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "outputs",
            "--json",
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )

    payload = _json_stdout(capsys)
    assert payload["jobs"][0]["label"] == "job"
    requested = payload["jobs"][0]["requested"]
    assert requested[0]["label"] == "b"
    assert requested[0]["rule"] == "make_b"
    assert requested[0]["node_path"].endswith("/b.txt")
    assert requested[0]["result_path"].endswith("/b.txt")


def test_subpipeline_labels_are_requestable_from_cli(tmp_path, capsys):
    """The CLI must finish the root and resolve qualified subpipeline requests."""
    factory = tmp_path / "subpipelines.py"
    factory.write_text(textwrap.dedent("""\

from necroflow import shell
from necroflow import Node, command, outputs, workflow

class Result(Node):
    filename = "result.txt"

@command
def build(value: str):
    result = outputs(Result)
    shell("touch {result}")
    return result

@workflow
def sample_pipeline(P, value):
    P.result = build(value=value)

@workflow
def factory(P, config):
    for sample in config["samples"]:
        sample_pipeline(P.subpipeline(f"samples/{sample}"), sample)
"""))
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory}:factory"\n'
        '".requests" = ["samples/B/result"]\n'
        'samples = ["A", "B"]\n'
    )

    main(
        [
            "outputs",
            "--json",
            "--nodes-dir",
            str(tmp_path / "nodes"),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )

    requested = _json_stdout(capsys)["jobs"][0]["requested"]
    assert [item["label"] for item in requested] == ["samples/B/result"]
    assert requested[0]["result_path"].endswith("/samples/B/result/result.txt")


def test_graph_json_lists_nodes_and_edges(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "graph",
            "--json",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    payload = _json_stdout(capsys)
    assert {node["label"] for node in payload["nodes"]} == {"a", "b"}
    assert len(payload["edges"]) == 1
    assert payload["jobs"][0]["label"] == "job"


def test_provenance_json_prints_metadata(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    main(
        [
            "--nodes-dir",
            str(nodes_dir),
            "--results-dir",
            str(tmp_path / "results"),
            str(job),
        ]
    )
    capsys.readouterr()
    output = _real_output(nodes_dir, "b.txt")

    main(["provenance", "--json", str(output)])

    payload = _json_stdout(capsys)
    assert payload["rule"] == "make_b"
    assert payload["config"]["v"] == "hello"
    assert payload["path"].endswith("/b.txt")


def test_graph_output_writes_rendered_dag(tmp_path, factory_file):
    """Graph output files must contain the same DOT DAG without executing it."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    graph = tmp_path / "graph.dot"

    main(
        [
            "graph",
            "--output",
            str(graph),
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    rendered = graph.read_text()
    assert "make_a" in rendered
    assert "make_b" in rendered
    assert rendered.startswith("digraph necroflow {")
    assert " -> " in rendered
    assert not list((tmp_path / "out").rglob("a.txt"))


_COOUTPUT_FACTORY_SRC = textwrap.dedent("""\
from necroflow.rules import Inputs, Outputs, Command
from necroflow import Node
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
class C(Node): filename = "c.txt"
make_pair = Command._create("make_pair", Inputs(v=str), Outputs(a=A, b=B), "touch {a} {b}")
use_a = Command._create("use_a", Inputs(a=A), Outputs(c=C), "cp {a} {c}")
def factory(P, cfg):
    P.a, P.b = make_pair(P, v=cfg["v"])
    P.c = use_a(P, P.a)
""")


def _graph_dot(tmp_path, capsys) -> tuple[str, dict]:
    """Return DOT text and the JSON graph for a co-output pipeline."""
    factory = tmp_path / "pipe.py"
    factory.write_text(_COOUTPUT_FACTORY_SRC)
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nv = "hello"\n')
    roots = [
        "--nodes-dir",
        str(tmp_path / "out"),
        "--results-dir",
        str(tmp_path / "out"),
        str(job),
    ]
    main(["graph", "--json", *roots])
    graph = _json_stdout(capsys)
    main(["graph", *roots])
    return capsys.readouterr().out, graph


def test_graph_dot_keys_nodes_and_clusters_cooutputs(tmp_path, capsys):
    """DOT output names Nodes by stable keys and boxes each call's co-outputs.

    Node ids match the JSON graph's keys, so the picture and machine-readable
    output describe the same Nodes; a dashed cluster shows which Nodes one
    command produces together.
    """
    dot, graph = _graph_dot(tmp_path, capsys)

    keys = {node["key"] for node in graph["nodes"]}
    for key in keys:
        assert f'"{key}" [label=' in dot
    for edge in graph["edges"]:
        assert f'"{edge["from"]}" -> "{edge["to"]}";' in dot
    assert dot.startswith("digraph necroflow {")
    assert dot.count("subgraph ") == 1
    assert "[required]" in dot
    assert not list((tmp_path / "out").rglob("*.txt"))


@pytest.mark.skipif(shutil.which("dot") is None, reason="Graphviz dot not installed")
def test_graph_dot_renders_with_graphviz(tmp_path, capsys):
    """Graphviz must accept the DOT text as is, so piping into it just works."""
    dot, _graph = _graph_dot(tmp_path, capsys)

    rendered = subprocess.run(
        ["dot", "-Tsvg"], input=dot, capture_output=True, text=True, check=True
    )

    assert "<svg" in rendered.stdout


def test_render_dot_escapes_quotes_and_backslashes_in_labels(tmp_path):
    """Labels are user-influenced text and must not break DOT quoting."""
    P = Pipeline(DAG(tmp_path))
    P.out = R_step1(P, v="x")

    dot = render_dot(P.dag.nodes, label=lambda node: 'say "hi" \\ ok')

    assert '[label="say \\"hi\\" \\\\ ok"];' in dot


def test_provenance_missing_metadata_errors_cleanly(tmp_path):
    """Provenance must report the exact absent metadata path for unknown outputs."""

    output = tmp_path / "unknown.txt"

    with pytest.raises(SystemExit, match="provenance metadata not found"):
        main(["provenance", str(output)])


def test_explain_rejects_unknown_label(tmp_path, factory_file):
    """Explain node filters must name a label present in the selected jobs."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit, match="explain label not found: absent"):
        main(
            [
                "explain",
                "--node",
                "absent",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )


def test_doctor_json_reports_invalid_resource_cap(tmp_path, factory_file, capsys):
    """Doctor must assign a stable issue code to malformed resource constraints."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit):
        main(
            [
                "doctor",
                "--json",
                "--constraint",
                "missing-separator",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )

    payload = _json_stdout(capsys)
    assert payload["issues"][0]["code"] == "NF_RESOURCE_INVALID"


def test_doctor_json_reports_locked_node_store(tmp_path, factory_file, capsys):
    """Doctor must detect the same exclusive node-store lock used by execution."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    nodes_dir = tmp_path / "nodes"
    lock_path = nodes_dir / ".rip" / "necroflow.lock"
    lock_path.parent.mkdir(parents=True)

    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(SystemExit):
            main(
                [
                    "doctor",
                    "--json",
                    "--nodes-dir",
                    str(nodes_dir),
                    "--results-dir",
                    str(tmp_path / "results"),
                    str(job),
                ]
            )

    payload = _json_stdout(capsys)
    assert payload["issues"][0]["code"] == "NF_NODESTORE_LOCKED"


def test_doctor_json_ok_for_valid_job(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "doctor",
            "--json",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    payload = _json_stdout(capsys)
    assert payload == {"issues": [], "ok": True}


def test_doctor_json_reports_multiple_pipeline_labels_as_info(tmp_path, capsys):
    """Aliased labels should be visible without making a runnable job invalid."""

    factory_file = tmp_path / "alias_pipe.py"
    factory_file.write_text(
        FACTORY_SRC.replace(
            "    P.b = make_b(P, P.a)",
            "    P.b = make_b(P, P.a)\n    P.alias = P.b",
        )
    )
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "doctor",
            "--json",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    payload = _json_stdout(capsys)
    assert payload["ok"] is True
    assert len(payload["issues"]) == 1
    issue = payload["issues"][0]
    assert issue["code"] == "NF_MULTIPLE_LABELS"
    assert issue["severity"] == "info"
    assert issue["job"] == "job"
    assert issue["labels"] == ["b", "alias"]
    assert issue["path"].endswith("/b.txt")


def test_doctor_text_prints_multiple_pipeline_labels_without_failing(tmp_path, capsys):
    """Informational findings must be printed while doctor still exits successfully."""

    factory_file = tmp_path / "alias_pipe.py"
    factory_file.write_text(
        FACTORY_SRC.replace(
            "    P.b = make_b(P, P.a)",
            "    P.b = make_b(P, P.a)\n    P.alias = P.b",
        )
    )
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "doctor",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    output = capsys.readouterr().out
    assert "info: NF_MULTIPLE_LABELS" in output
    assert "doctor: ok" not in output


def test_doctor_json_reports_invalid_result_path(
    tmp_path, factory_file, monkeypatch, capsys
):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    def reject(_path):
        raise ValueError("simulated PATH_MAX failure")

    monkeypatch.setattr(cli_core, "_check_path_limits", reject)

    with pytest.raises(SystemExit) as excinfo:
        main(
            [
                "doctor",
                "--json",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )

    assert excinfo.value.code == 1
    payload = _json_stdout(capsys)
    assert payload["ok"] is False
    assert any(issue["code"] == "NF_RESULT_PATH_INVALID" for issue in payload["issues"])


def test_doctor_json_reports_missing_pipeline(tmp_path, capsys):
    job = tmp_path / "job.toml"
    job.write_text('v = "hello"\n')

    with pytest.raises(SystemExit) as excinfo:
        main(
            [
                "doctor",
                "--json",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )

    assert excinfo.value.code == 1
    payload = _json_stdout(capsys)
    assert payload["ok"] is False
    assert payload["issues"][0]["code"] == "NF_CONFIG_MISSING_PIPELINE"


def test_doctor_json_reports_bad_request_label(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(
        f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n".requests" = ["missing"]\n'
    )

    with pytest.raises(SystemExit):
        main(
            [
                "doctor",
                "--json",
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )

    payload = _json_stdout(capsys)
    assert payload["issues"][0]["code"] == "NF_REQUEST_LABEL_NOT_FOUND"


def test_doctor_json_reports_invalid_shellpath(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    with pytest.raises(SystemExit):
        main(
            [
                "doctor",
                "--json",
                "--shellpath",
                str(tmp_path / "missing-shell"),
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )

    payload = _json_stdout(capsys)
    assert payload["issues"][0]["code"] == "NF_SHELLPATH_INVALID"


def test_doctor_text_reports_success_and_errors(tmp_path, factory_file, capsys):
    """Doctor text mode must be concise while retaining stable issue codes."""

    valid = tmp_path / "valid.toml"
    valid.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    main(
        [
            "doctor",
            "--nodes-dir",
            str(tmp_path / "valid-out"),
            "--results-dir",
            str(tmp_path / "valid-out"),
            str(valid),
        ]
    )
    assert capsys.readouterr().out.strip() == "doctor: ok"

    invalid = tmp_path / "invalid.toml"
    invalid.write_text('v = "hello"\n')
    with pytest.raises(SystemExit):
        main(
            [
                "doctor",
                "--nodes-dir",
                str(tmp_path / "invalid-out"),
                "--results-dir",
                str(tmp_path / "invalid-out"),
                str(invalid),
            ]
        )
    assert "NF_CONFIG_MISSING_PIPELINE" in capsys.readouterr().out


def test_explain_text_prints_state_and_reasons(tmp_path, factory_file, capsys):
    """Explain text mode must expose the same actionable state reasons as JSON."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "explain",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    output = capsys.readouterr().out
    assert "state: missing" in output
    assert "will_run: true" in output
    assert "reason: output_missing" in output
    assert "resources: threads=1" in output


def _explain_by_label(payload):
    return {
        output["label"]: call for call in payload["calls"] for output in call["outputs"]
    }


def test_explain_json_reports_stale_causes(tmp_path, factory_file, capsys):
    """Explain must distinguish forced, incomplete, and changed-parent staleness."""

    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    capsys.readouterr()

    main(
        [
            "explain",
            "--json",
            "--invalidate",
            "b",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    forced = _explain_by_label(_json_stdout(capsys))
    assert {reason["kind"] for reason in forced["b"]["reasons"]} == {
        "forced_invalidation"
    }

    b_output = _real_output(outdir, "b.txt")
    record = b_output.parent / ".rip" / "dependencies.toml"
    committed = record.read_text()
    record.unlink()
    main(
        [
            "explain",
            "--json",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    incomplete = _explain_by_label(_json_stdout(capsys))
    assert {reason["kind"] for reason in incomplete["b"]["reasons"]} == {
        "incomplete_run"
    }
    record.write_text(committed)

    time.sleep(0.05)
    _real_output(outdir, "a.txt").write_text("changed")
    # Explain never reads whole outputs; a dry run stores the edited hash.
    main(
        [
            "--dry-run",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    capsys.readouterr()
    main(
        [
            "explain",
            "--json",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    changed = _explain_by_label(_json_stdout(capsys))
    assert "parent_content_changed" in {
        reason["kind"] for reason in changed["b"]["reasons"]
    }


def test_explain_leaves_consumers_of_unhashed_parents_undecided(tmp_path, capsys):
    """Explain never reads whole outputs or writes the node store.

    It holds no lock and may run beside a real run, so a parent whose stored
    hash is no longer trusted leaves its consumer undecided, and that
    consumer's descendants with it, rather than being hashed.
    """
    factory = tmp_path / "pipe.py"
    factory.write_text(textwrap.dedent("""\

from necroflow import shell
from necroflow import Node, command, outputs
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
class C(Node): filename = "c.txt"
@command
def make_a(v: str):
    a = outputs(A)
    shell("echo {v} > {a}")
    return a
@command
def make_b(a: A):
    b = outputs(B)
    shell("cat {a} > {b}")
    return b
@command
def make_c(b: B):
    c = outputs(C)
    shell("cat {b} > {c}")
    return c
def factory(P, cfg):
    P.a = make_a(P, v=cfg["v"])
    P.b = make_b(P, P.a)
    P.c = make_c(P, P.b)
"""))
    hash_log = tmp_path / "hashes.log"
    plugin = tmp_path / "logging_hasher.py"
    plugin.write_text(textwrap.dedent(f"""\
        from necroflow.hashers import Blake3Hasher
        class LoggingHasher(Blake3Hasher):
            def hash_path(self, path, threads):
                with open({str(hash_log)!r}, "a") as log:
                    log.write("hash\\n")
                return super().hash_path(path, threads)
    """))
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"
    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    capsys.readouterr()
    a_output = _real_output(outdir, "a.txt")
    hash_file = a_output.parent / ".rip" / "a.txt.hash"
    a_output.write_text("edited")
    newer = hash_file.stat().st_mtime_ns + 1_000_000
    os.utime(a_output, ns=(newer, newer))
    stored = hash_file.read_bytes()
    stored_mtime = hash_file.stat().st_mtime_ns

    main(
        [
            "explain",
            "--json",
            "--hasher",
            f"{plugin}:LoggingHasher",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )

    calls = _explain_by_label(_json_stdout(capsys))
    assert calls["a"]["will_run"] is False
    assert calls["b"]["state"] == "undecided"
    assert calls["b"]["will_run"] is None
    assert calls["b"]["reasons"] == [
        {"kind": "parent_hash_unchecked", "parent_key": calls["a"]["outputs"][0]["key"]}
    ]
    assert calls["c"]["state"] is None
    assert calls["c"]["will_run"] is None
    assert calls["c"]["reasons"] == [{"kind": "parent_undecided"}]
    assert not hash_log.exists()
    assert hash_file.read_bytes() == stored
    assert hash_file.stat().st_mtime_ns == stored_mtime


def test_explain_json_reports_missing_and_up_to_date(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    outdir = tmp_path / "out"

    main(
        [
            "explain",
            "--json",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    missing = _json_stdout(capsys)
    by_label = _explain_by_label(missing)
    assert by_label["a"]["will_run"] is True
    assert by_label["a"]["reasons"][0]["kind"] == "output_missing"

    main(["--nodes-dir", str(outdir), "--results-dir", str(outdir), str(job)])
    capsys.readouterr()
    main(
        [
            "explain",
            "--json",
            "--nodes-dir",
            str(outdir),
            "--results-dir",
            str(outdir),
            str(job),
        ]
    )
    cached = _json_stdout(capsys)
    by_label = _explain_by_label(cached)
    assert by_label["a"]["will_run"] is False
    assert by_label["a"]["reasons"][0]["kind"] == "up_to_date"


def test_explain_json_node_filter(tmp_path, factory_file, capsys):
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')

    main(
        [
            "explain",
            "--json",
            "--node",
            "b",
            "--nodes-dir",
            str(tmp_path / "out"),
            "--results-dir",
            str(tmp_path / "out"),
            str(job),
        ]
    )

    payload = _json_stdout(capsys)
    assert [
        output["label"] for call in payload["calls"] for output in call["outputs"]
    ] == ["b"]


def test_cli_run_prints_progress_through_the_necroflow_logger(tmp_path, factory_file):
    """The CLI, not the library, gives the necroflow logger its terminal handler."""
    log = logging.getLogger("necroflow")
    saved_handlers, saved_level = log.handlers[:], log.level
    log.handlers.clear()
    try:
        job = tmp_path / "job.toml"
        job.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
        main(
            [
                "--nodes-dir",
                str(tmp_path / "out"),
                "--results-dir",
                str(tmp_path / "out"),
                str(job),
            ]
        )
        assert len(log.handlers) == 1
        assert log.level == logging.INFO
    finally:
        log.handlers[:] = saved_handlers
        log.setLevel(saved_level)


def test_node_json_resources_match_call_resources(tmp_path):
    """Node entries must report the owning call's declared thread count."""

    @command(threads=3)
    def use_all():
        result = outputs(Out)
        shell("touch {result}")
        return result

    dag = DAG(tmp_path)
    pipeline = Pipeline(dag)
    pipeline.result = use_all(pipeline)
    dag.bind_thread_cap(3)

    payload = _graph_payload(dag, [])

    assert pipeline.result.rule_call.resources["threads"] == 3
    assert payload["nodes"][0]["resources"]["threads"] == 3


def test_outputs_paths_stable_across_hash_seeds(tmp_path):
    """Node types defined in the job's pipeline file fingerprint identically per process.

    The job-TOML loader once named the synthetic module with randomized
    ``hash()``, so every process derived a new ``__module__`` for pipeline-local
    Node types and a new output digest (GitHub issue #1). Separate processes
    with different ``PYTHONHASHSEED`` values must agree on output paths.
    """
    pipeline = tmp_path / "pipeline.py"
    pipeline.write_text(
        "import necroflow as nf\n\n\n"
        "class Text(nf.Node):\n"
        '    filename = "out.txt"\n\n\n'
        "@nf.command\n"
        "def emit(word: str):\n"
        "    text = nf.outputs(Text)\n"
        '    nf.shell("echo {word} > {text}")\n'
        "    return text\n\n\n"
        "@nf.workflow\n"
        "def job(P: nf.Pipeline, config: dict) -> None:\n"
        '    P.text = emit(word=config["word"])\n'
    )
    job = tmp_path / "job.toml"
    job.write_text(f'".pipeline" = "{pipeline}:job"\nword = "hello"\n')
    cli = Path(sys.executable).with_name("necroflow")

    def node_paths(seed):
        env = {**os.environ, "PYTHONHASHSEED": seed}
        result = subprocess.run(
            [
                str(cli),
                "outputs",
                "--json",
                "--nodes-dir",
                str(tmp_path / "nodes"),
                "--results-dir",
                str(tmp_path / "results"),
                str(job),
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=tmp_path,
            check=True,
        )
        payload = json.loads(result.stdout)
        return [row["node_path"] for row in payload["jobs"][0]["requested"]]

    assert node_paths("1") == node_paths("2") == node_paths("3")
