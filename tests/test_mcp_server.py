"""Tests for the optional necroflow MCP server: read-only tool wrappers over CLI payloads."""

import textwrap

import pytest

pytest.importorskip("mcp")

import necroflow.cli as cli_core
import necroflow.mcp_server as mcp_server

FACTORY_SRC = textwrap.dedent("""\

from necroflow import shell
from necroflow import Pipeline, Node, command, outputs
class A(Node): filename = "a.txt"
class B(Node): filename = "b.txt"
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
def job_toml(tmp_path, factory_file):
    t = tmp_path / "job.toml"
    t.write_text(f'".pipeline" = "{factory_file}:factory"\nv = "hello"\n')
    return t


@pytest.fixture
def roots(tmp_path):
    return str(tmp_path / "nodes"), str(tmp_path / "results")


def test_graph_matches_cli_payload(job_toml, roots):
    """The MCP graph tool must return the same shape as `necroflow graph --json`."""
    nodes_dir, results_dir = roots
    payload = mcp_server.graph(
        [str(job_toml)], nodes_dir=nodes_dir, results_dir=results_dir
    )
    rules = sorted(node["rule"] for node in payload["nodes"])
    assert rules == ["make_a", "make_b"]
    assert payload["edges"] == [
        {
            "from": next(n for n in payload["nodes"] if n["rule"] == "make_a")["key"],
            "to": next(n for n in payload["nodes"] if n["rule"] == "make_b")["key"],
        }
    ]


def test_outputs_lists_requested_result_path(job_toml, roots):
    """outputs() must report the requested node's node-store and result paths."""
    nodes_dir, results_dir = roots
    payload = mcp_server.outputs(
        [str(job_toml)], nodes_dir=nodes_dir, results_dir=results_dir
    )
    [job] = payload["jobs"]
    [requested] = job["requested"]
    assert requested["rule"] == "make_b"
    assert requested["result_path"].endswith("/<datetime>/b/b.txt")


def test_outputs_accepts_pipeline_and_requests_overrides(tmp_path, factory_file, roots):
    """outputs() passes pipeline, requests and patches through like the CLI flags."""
    nodes_dir, results_dir = roots
    job = tmp_path / "bare.toml"
    job.write_text('v = "base"\n')
    patch = tmp_path / "patch.toml"
    patch.write_text('v = "hello"\n')
    payload = mcp_server.outputs(
        [str(job)],
        nodes_dir=nodes_dir,
        results_dir=results_dir,
        pipeline=f"{factory_file}:factory",
        requests=["a"],
        patches=[str(patch)],
    )
    [job_payload] = payload["jobs"]
    [requested] = job_payload["requested"]
    assert requested["rule"] == "make_a"


def test_doctor_reports_ok_for_valid_job(job_toml, roots):
    """A runnable job TOML must produce doctor(ok=True) with no error-severity issues."""
    nodes_dir, results_dir = roots
    payload = mcp_server.doctor(
        [str(job_toml)], nodes_dir=nodes_dir, results_dir=results_dir
    )
    assert payload["ok"] is True


def test_explain_lists_calls_that_would_run(job_toml, roots):
    """On an empty store every call has missing outputs, so every call will run."""
    nodes_dir, results_dir = roots
    payload = mcp_server.explain(
        [str(job_toml)],
        nodes_dir=nodes_dir,
        results_dir=results_dir,
    )
    calls = {call["rule"]: call for call in payload["calls"]}
    assert set(calls) == {"make_a", "make_b"}
    assert calls["make_a"]["will_run"] is True
    assert calls["make_b"]["will_run"] is True


def test_explain_node_filters_to_one_label(job_toml, roots):
    """--node semantics: explain(node=...) must narrow to the single matching label."""
    nodes_dir, results_dir = roots
    payload = mcp_server.explain(
        [str(job_toml)], node="a", nodes_dir=nodes_dir, results_dir=results_dir
    )
    assert [call["rule"] for call in payload["calls"]] == ["make_a"]


def test_provenance_reads_metadata_after_run(job_toml, roots):
    """provenance() must read back the rule and hash recorded by a real run."""
    nodes_dir, results_dir = roots
    cli_core.main(
        ["run", "--nodes-dir", nodes_dir, "--results-dir", results_dir, str(job_toml)]
    )
    graph_payload = mcp_server.graph(
        [str(job_toml)], nodes_dir=nodes_dir, results_dir=results_dir
    )
    b_node = next(n for n in graph_payload["nodes"] if n["rule"] == "make_b")
    payload = mcp_server.provenance(b_node["path"])
    assert payload["rule"] == "make_b"
    assert payload["provenance_hash"]


def test_graph_missing_job_raises_runtime_error_not_systemexit(roots):
    """A bad job path must surface as RuntimeError, never SystemExit, so the MCP
    server process stays alive across a single bad tool call."""
    nodes_dir, results_dir = roots
    with pytest.raises(RuntimeError, match="job file not found"):
        mcp_server.graph(
            ["/no/such/job.toml"], nodes_dir=nodes_dir, results_dir=results_dir
        )


def test_provenance_missing_output_raises_runtime_error(tmp_path):
    """provenance() on a path with no .rip metadata must raise RuntimeError cleanly."""
    missing = tmp_path / "nowhere.txt"
    with pytest.raises(RuntimeError, match="provenance metadata not found"):
        mcp_server.provenance(str(missing))


def test_main_defaults_to_stdio(monkeypatch):
    """No --transport flag must run the default stdio transport, no host/port kwargs."""
    calls = []
    monkeypatch.setattr(mcp_server.mcp, "run", lambda **kwargs: calls.append(kwargs))
    mcp_server.main([])
    assert calls == [{}]


def test_main_http_transport_forwards_host_and_port(monkeypatch):
    """--transport http must forward --host/--port to MCPServer.run as streamable-http."""
    calls = []
    monkeypatch.setattr(
        mcp_server.mcp, "run", lambda *args, **kwargs: calls.append((args, kwargs))
    )
    mcp_server.main(["--transport", "http", "--host", "0.0.0.0", "--port", "9999"])
    assert calls == [
        ((), {"transport": "streamable-http", "host": "0.0.0.0", "port": 9999})
    ]


def test_main_http_transport_defaults_host_and_port(monkeypatch):
    """--transport http with no --host/--port must fall back to 127.0.0.1:8000."""
    calls = []
    monkeypatch.setattr(
        mcp_server.mcp, "run", lambda *args, **kwargs: calls.append((args, kwargs))
    )
    mcp_server.main(["--transport", "http"])
    assert calls == [
        ((), {"transport": "streamable-http", "host": "127.0.0.1", "port": 8000})
    ]
