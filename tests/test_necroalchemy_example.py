"""The necroalchemy example job runs end to end, then stays cached."""

import json
import os
import shutil
from pathlib import Path

from necroflow import cli

ROOT = Path(__file__).resolve().parents[1]
JOB = "examples/necroalchemy_job.toml"


def test_necroalchemy_example_runs_and_then_stays_cached(tmp_path, monkeypatch, capsys):
    # The job names its factory relative to the project root, as `make example` runs it.
    monkeypatch.chdir(ROOT)
    # Every command sleeps 1-3 s to make parallelism visible; a no-op `sleep`
    # first on PATH skips that without touching the example's recipes.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "sleep").symlink_to(shutil.which("true"))
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    nodes = ["--nodes-dir", str(tmp_path / "nodes")]

    cli.main(["run", *nodes, "--results-dir", str(tmp_path / "results"), JOB])
    capsys.readouterr()
    cli.main(["explain", "--json", *nodes, JOB])
    calls = json.loads(capsys.readouterr().out)["calls"]

    assert len(calls) == 69  # 3 words x 2 values of n, sharing common calls
    assert {call["will_run"] for call in calls} == {False}
