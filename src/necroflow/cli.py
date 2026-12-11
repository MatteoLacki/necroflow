"""necroflow CLI — run pipelines from job TOML files with __grid expansion.

Terms used in this file
-----------------------
pipeline_spec — the raw '.pipeline' string from the job TOML,
                e.g. 'pipelines/rna.py:build'.  Resolved by load_callable from
                a file path and a function name.

workflow      — a user-supplied Python function loaded from a pipeline_spec.
                Signature: build_workflow(Pipeline, config: dict) -> None.

job TOML      — a TOML file describing one run: which workflow to call, which
                outputs to request, and what config parameters to pass.
                Must contain a '.pipeline' key; all other keys become config.

combo         — one expanded parameter combination produced by __grid
                expansion of a job TOML.  A single job TOML with two
                __grid axes of size M×N yields M*N combos.

request       — the subset of Pipeline nodes that the DAG must produce for a
                given combo.  Defaults to the pipeline's sink nodes (leaves).
                Overridden by '.requests' in the job TOML (list of
                Pipeline label strings).
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path
from typing import Callable, TypeAlias

import tomlkit
import tomllib

from necroflow import (
    DAG,
    Node,
    Pipeline,
    fifo_scheduler,
)
from necroflow import logger as _logger
from necroflow.config import iter_job_configs, load_callable
from necroflow.dag import parse_resource
from necroflow.fs import _check_path_limits, _normalize_shellpath
from necroflow.hashers import (
    DEFAULT_HASHER,
    Hasher,
    TimedHasher,
    load_hasher,
    tagged_hash,
)
from necroflow.planning import plan_execution
from necroflow.preflight import check_ready
from necroflow.rule_call import ancestor_call_keys, provenance_config
from necroflow.rules import default_thread_cap


@dataclass(frozen=True)
class _RequestedOutput:
    label: str
    node: Node


_Combo: TypeAlias = tuple[str, Pipeline, list[_RequestedOutput]]


def _load_validators(specs: list[str]) -> list[Callable]:
    """Load config validators and report import failures as CLI errors."""
    validators: list[Callable] = []
    for spec in specs:
        try:
            validators.append(load_callable(spec, kind="validation"))
        except Exception as exc:
            raise SystemExit(f"error: {exc}") from exc
    return validators


def _load_scheduler(spec: str) -> Callable:
    """Resolve the built-in FIFO scheduler or load a user scheduler."""
    if spec == "fifo":
        return fifo_scheduler
    try:
        return load_callable(spec, kind="scheduler")
    except Exception as exc:
        raise SystemExit(
            "error: --scheduler must be fifo or "
            f"path.py:function; got {spec!r}: {exc}"
        ) from exc


def _load_reporter(spec: str) -> Callable:
    """Load a callback for each completed job's execution summary."""
    try:
        return load_callable(spec, kind="reporter")
    except Exception as exc:
        raise SystemExit(
            f"error: --reporter must be path.py:function; got {spec!r}: {exc}"
        ) from exc


def _load_hasher(spec: str) -> Hasher:
    """Resolve a built-in hasher name or load a user hasher class."""
    try:
        return load_hasher(spec)
    except Exception as exc:
        raise SystemExit(
            "error: --hasher must be blake3, sha256 or "
            f"path.py:ClassName; got {spec!r}: {exc}"
        ) from exc


def _validate_job_config(
    job_config, validators: list[Callable], job_path: Path
) -> None:
    """Run every validator against one expanded job configuration."""
    for validator in validators:
        try:
            validator(job_config.config)
        except Exception as exc:
            name = getattr(validator, "__name__", repr(validator))
            raise ValueError(
                f"validation {name!r} failed for {job_path} [{job_config.label}]: {exc}"
            ) from exc


def _dedupe_preserve_order(labels: list[str]) -> list[str]:
    """Remove duplicate labels without changing first-seen order."""
    # Unlike dict, set does not preserve insertion order: it's session specific
    seen = set()
    result = []
    for label in labels:
        if label not in seen:
            seen.add(label)
            result.append(label)
    return result


def _load_reap_labels(path: Path, names: list[str]) -> list[str]:
    """Load named invalidation-label sets from a reap TOML file."""
    if not names:
        return []
    if not path.exists():
        raise SystemExit(f"error: reap file not found: {path}")
    doc = tomlkit.parse(path.read_text(encoding="utf-8"))
    labels: list[str] = []
    for name in names:
        if name not in doc:
            raise SystemExit(f"error: reap target set {name!r} not found in {path}")
        value = doc[name]
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise SystemExit(
                f"error: reap target set {name!r} must be a list of strings"
            )
        labels.extend(value)
    return labels


def _resolve_invalidation_keys(pipeline, labels: list[str]) -> set[Path]:
    """Translate invalidation labels into canonical RuleCall keys."""
    if not labels:
        return set()
    missing = [label for label in labels if label not in pipeline.labels]
    if missing:
        raise SystemExit(f"error: invalidation labels not found in pipeline: {missing}")
    return {pipeline[label].rule_call.relative_path for label in labels}


def _resolve_request(pipeline, labels: list[str] | None) -> list[_RequestedOutput]:
    """Resolve explicit labels, or all labels bound to pipeline sinks."""
    pipeline._assert_finished()
    if labels is None:
        sinks = {node.relative_path for node in pipeline.sinks()}
        return [
            _RequestedOutput(label, pipeline[label])
            for label in pipeline.labels
            if pipeline[label].relative_path in sinks
        ]
    missing = [label for label in labels if label not in pipeline.labels]
    if missing:
        raise SystemExit(f"error: request labels not found in pipeline: {missing}")
    return [_RequestedOutput(label, pipeline[label]) for label in labels]


# Each publication of a job's results is a snapshot folder named by its UTC
# creation time; the newest one is found by parsing those names. Before a run,
# result paths show SNAPSHOT_TOKEN in place of the folder name.
SNAPSHOT_TOKEN = "<datetime>"
_SNAPSHOT_TIME_FORMAT = "%Y-%m-%dT%H-%M-%SZ"
# As long as any snapshot name, for checking path limits before one exists.
_SNAPSHOT_NAME_EXAMPLE = "0000-00-00T00-00-00Z"
# Files a snapshot holds beside its outputs and the job's <job>.toml.
_SNAPSHOT_FILE_STEMS = ("manifest", "execution")


def _validate_result_paths(results_dir: Path, combos: list[_Combo]) -> None:
    """Validate requested result paths against the destination filesystem."""
    for job_label, _pipeline, request in combos:
        if job_label in _SNAPSHOT_FILE_STEMS:
            raise ValueError(
                f"job name {job_label!r} is reserved: the snapshot's "
                f"{job_label}.toml would collide with the job's own copy"
            )
        for binding in request:
            path = (
                results_dir
                / job_label
                / _SNAPSHOT_NAME_EXAMPLE
                / _result_relative_path(binding.node, binding.label)
            )
            try:
                _check_path_limits(path.absolute())
            except ValueError as exc:
                raise ValueError(
                    f"result path for Pipeline label {binding.label!r} is invalid: "
                    f"{exc}"
                ) from exc


def _preflight_result_paths(results_dir: Path, combos: list[_Combo]) -> None:
    """Fail a CLI command cleanly when a requested result path is impossible."""
    try:
        _validate_result_paths(results_dir, combos)
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc


def _resolve_roots(args) -> tuple[Path, Path]:
    """Resolve CLI options into node and result roots, applying defaults."""
    return (
        args.nodes_dir if args.nodes_dir is not None else Path("nodes"),
        args.results_dir if args.results_dir is not None else Path("results"),
    )


def _build_dag_from_jobs(args, *, nodes_dir: Path):
    """Compile expanded jobs into a shared DAG, requests, and invalidations."""
    invalidation_labels = _dedupe_preserve_order(
        list(getattr(args, "invalidate", []))
        + _load_reap_labels(
            getattr(args, "reap_file", Path("reap.toml")), getattr(args, "reap", [])
        )
    )
    validation_specs = getattr(args, "validation", [])
    validators = _load_validators(validation_specs) if validation_specs else []
    dag = _new_dag(args, nodes_dir)
    shellpath = _normalize_arg_shellpath(args)
    combos: list[_Combo] = []
    job_origins: dict[str, tuple[Path, int]] = {}
    forced_stale_call_keys: set[Path] = set()

    for job_path_str in args.jobs:
        job_path = Path(job_path_str)
        try:
            for index, job_config in enumerate(_job_configs(args, job_path), start=1):
                _claim_job_name(job_origins, job_config.label, job_path, index)
                if validators:
                    _validate_job_config(job_config, validators, job_path)
                pipeline = _run_workflow(dag, job_config, shellpath)
                request = _resolve_request(pipeline, job_config.request_labels)
                forced_stale_call_keys.update(
                    _resolve_invalidation_keys(pipeline, invalidation_labels)
                )
                dag.require(binding.node for binding in request)
                combos.append((job_config.label, pipeline, request))
        except SystemExit:
            raise
        except Exception as exc:
            raise SystemExit(f"error: {exc}") from exc

    try:
        dag.validate_resources()
        dag.bind_thread_cap(_parse_resource_caps(args)["threads"])
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc
    return dag, combos, forced_stale_call_keys


def _job_configs(args, job_path: Path):
    """Yield one job file's configs with every command-line override applied."""
    return _apply_cli_overrides(
        iter_job_configs(
            job_path,
            require_pipeline=getattr(args, "pipeline", None) is None,
            short_names=not getattr(args, "long_names", False),
            patches=getattr(args, "patches", []),
            config_settings=getattr(args, "config_settings", []),
            config_table=getattr(args, "configtable", None),
        ),
        args,
        job_path,
    )


def _apply_cli_overrides(job_configs, args, job_path: Path):
    """Let ``--pipeline`` and ``--request`` take precedence over the job TOML.

    A job whose grid or config table varies an overridden key is rejected: the
    override would give every one of those configurations the same value.
    """
    pipeline_spec = getattr(args, "pipeline", None)
    request_labels = getattr(args, "requests", None)
    overrides = {
        ".pipeline": ("--pipeline", pipeline_spec, "pipeline_spec"),
        ".requests": ("--request", request_labels, "request_labels"),
    }
    seen: dict[str, list] = {key: [] for key in overrides}
    for job_config in job_configs:
        for key, (flag, override, field) in overrides.items():
            if override is None:
                continue
            value = getattr(job_config, field)
            if seen[key] and value not in seen[key]:
                raise ValueError(
                    f"job TOML {job_path} varies '{key}' across its expanded "
                    f"configurations, which {flag} would make identical"
                )
            seen[key].append(value)
        yield replace(
            job_config,
            pipeline_spec=pipeline_spec or job_config.pipeline_spec,
            request_labels=(
                job_config.request_labels
                if request_labels is None
                else list(request_labels)
            ),
        )


def _new_dag(args, nodes_dir: Path) -> DAG:
    """Create the shared DAG with optional resource limits from ``--resources``."""
    resource_path = getattr(args, "resources", None)
    try:
        resources = (
            tomlkit.parse(Path(resource_path).read_text(encoding="utf-8"))
            if resource_path
            else None
        )
        return DAG(nodes_dir, resources=resources)
    except (OSError, ValueError, TypeError) as exc:
        raise SystemExit(f"error: resources: {exc}") from exc


def _claim_job_name(
    job_origins: dict[str, tuple[Path, int]], label: str, job_path: Path, index: int
) -> None:
    """Record a job name, rejecting one another configuration already uses."""
    previous = job_origins.get(label)
    if previous is not None:
        previous_path, previous_index = previous
        suggestion = (
            "Change grid values or .label markers to give each "
            "configuration a unique job name."
            if previous_path == job_path
            else "Rename one job TOML file to give each job a unique name."
        )
        raise ValueError(
            f"duplicate job name {label!r}: "
            f"{previous_path} (configuration {previous_index}) and "
            f"{job_path} (configuration {index}) would share a results "
            f"directory. {suggestion}"
        )
    job_origins[label] = (job_path, index)


def _run_workflow(dag: DAG, job_config, shellpath: str | None) -> Pipeline:
    """Call a job's workflow on a fresh Pipeline and finish its construction."""
    workflow_fn = load_callable(job_config.pipeline_spec, kind="pipeline")
    pipeline = Pipeline(dag, shellpath=shellpath)
    if workflow_fn(pipeline, job_config.config) is not None:
        raise TypeError(
            f"workflow {job_config.pipeline_spec!r} must mutate "
            "the supplied Pipeline and return None"
        )
    pipeline.finish()
    return pipeline


def _normalize_arg_shellpath(args) -> str | None:
    """Normalize --shellpath and present validation failures as CLI errors."""
    try:
        return _normalize_shellpath(getattr(args, "shellpath", None))
    except ValueError as exc:
        raise SystemExit(f"error: {exc}") from exc


def _parse_resource_caps(args) -> dict[str, int | float]:
    """Parse core and named constraint options into scheduler capacities."""
    cores = args.cores.strip()
    resource_caps = {
        "threads": default_thread_cap() if cores.lower() == "all" else int(cores)
    }
    for kv in args.constraints:
        if "=" not in kv:
            raise SystemExit(f"error: --constraint expects KEY=VALUE, got {kv!r}")
        k, v = kv.split("=", 1)
        resource_caps[k.strip()] = parse_resource(v.strip())
    return resource_caps


def _json_ready(value):
    """Recursively convert internal values into JSON-serializable values."""
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _json_ready(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_ready(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    try:
        return value.unwrap()
    except AttributeError:
        return str(value)


def _emit_json(payload) -> None:
    """Print a stable, human-readable JSON representation of a payload."""
    print(json.dumps(_json_ready(payload), indent=2, sort_keys=True))


def _node_display_label(node, label: str | None = None) -> str:
    """Choose the visible label used for one node in CLI output."""
    return (
        label
        or node.rule_call.dag.label_for(node)
        or node.output_name
        or (type(node).__name__ if type(node) else "output")
    )


def _result_relative_path(node, label: str | None = None) -> Path:
    """Build one requested output's label-based relative result path."""
    if node.path is None:
        raise ValueError("node path has not been resolved")
    return Path(_node_display_label(node, label)) / node.path.name


def _node_json(node, state: str | None = None) -> dict:
    """Serialize one node and its execution metadata for CLI JSON.

    `state` is the owning call's planned verdict value, when one is known.
    """
    data = {
        "key": node.relative_path.as_posix(),
        "relative_path": node.relative_path.as_posix(),
        "label": node.rule_call.dag.label_for(node),
        "labels": list(node.rule_call.dag.labels_for(node)),
        "output_name": node.output_name,
        "rule": node.rule.__name__ if node.rule else "unknown",
        "node_type": type(node).__name__,
        "state": state,
        "path": str(node.path) if node.path is not None else None,
        "resources": dict(node.rule_call.resources),
        "constraints": dict(node.rule_call.resource_requests) if node.rule else {},
        "config": dict(node.config),
    }
    return data


def _edge_json(nodes: list) -> list[dict]:
    """Serialize every parent edge of the given nodes."""
    return [
        {
            "from": parent.relative_path.as_posix(),
            "to": node.relative_path.as_posix(),
        }
        for node in nodes
        for parent in node.parents
    ]


def _outputs_payload(combos, *, results_dir: Path) -> dict:
    """Describe requested node-store and visible result paths for each job."""
    jobs = []
    for label, pipeline, request in combos:
        requested = []
        for binding in request:
            node = binding.node
            result_rel = _result_relative_path(node, binding.label)
            requested.append(
                {
                    "label": binding.label,
                    "node_key": node.relative_path.as_posix(),
                    "rule": node.rule.__name__ if node.rule else "unknown",
                    "node_path": str(node.path),
                    "result_path": str(
                        results_dir / label / SNAPSHOT_TOKEN / result_rel
                    ),
                    "relative_path": result_rel.as_posix(),
                    "node_relative_path": node.relative_path.as_posix(),
                }
            )
        jobs.append({"label": label, "requested": requested})
    return {"jobs": jobs}


def _graph_payload(dag, combos) -> dict:
    """Serialize a DAG, its edges, and per-job requests for graph JSON."""
    requested = {node.relative_path for node in dag.required_nodes}
    return {
        "nodes": [
            {
                **_node_json(node),
                "requested": node.relative_path in requested,
            }
            for node in dag.nodes
        ],
        "edges": _edge_json(dag.nodes),
        "jobs": [
            {
                "label": label,
                "requested": [
                    binding.node.relative_path.as_posix() for binding in request
                ],
            }
            for label, _pipeline, request in combos
        ],
    }


def _provenance_payload(path: Path) -> dict:
    """Read one output's stored provenance into a CLI payload."""
    rip = path.parent / ".rip" / "dependencies.toml"
    if not rip.exists():
        raise SystemExit(f"error: provenance metadata not found: {rip}")
    doc = tomllib.loads(rip.read_text(encoding="utf-8"))
    identity = doc.get("identity", {})
    return {
        "path": str(path),
        "rule": doc.get("rule", ""),
        "location": identity.get("location", ""),
        "provenance_hash": identity.get("provenance_hash", ""),
        "config": _json_ready(provenance_config(doc)),
        "resources": _json_ready(doc.get("resources", {})),
        "execution": _json_ready(doc.get("execution", {})),
    }


def _explain_payload(args) -> dict:
    """Plan requested calls and explain their cache classification."""
    nodes_dir, _results_dir = _resolve_roots(args)
    dag, combos, forced_stale_call_keys = _build_dag_from_jobs(
        args, nodes_dir=nodes_dir
    )
    thread_cap = _parse_resource_caps(args)["threads"]
    dag.bind_thread_cap(thread_cap)
    # Explain holds no lock and may run beside a real run: it never reads
    # whole outputs, so untrusted stored hashes leave consumers undecided.
    plan = plan_execution(
        dag,
        forced_stale_call_keys=forced_stale_call_keys,
        hasher=_load_hasher(args.hasher),
        hash_threads=thread_cap,
        hash_untrusted_parents=False,
    )
    active = plan.active
    active_keys = plan.active_keys
    labels = {
        label: pipeline[label]
        for _job_label, pipeline, _request in combos
        for label in pipeline.labels
        if pipeline[label].rule_call.relative_path in active_keys
    }
    if args.node:
        if args.node not in labels:
            raise SystemExit(f"error: explain label not found: {args.node}")
        wanted = labels[args.node].rule_call.relative_path
        active = [call for call in active if call.relative_path == wanted]
    calls = []
    for call in active:
        try:
            command = call.resolve()
        except Exception as exc:
            command = f"<error: {exc}>"
        verdict = plan.verdicts.get(call.relative_path)
        state = None if verdict is None else verdict.value
        calls.append(
            {
                "key": call.relative_path.as_posix(),
                "rule": call.rule.__name__,
                "state": state,
                "will_run": None if verdict is None else verdict.will_run,
                "workdir": str(call.workdir),
                "resources": dict(call.resources),
                "constraints": dict(call.resource_requests),
                "config": dict(call.config),
                "command": command,
                "reasons": plan.reasons[call.relative_path],
                "outputs": [_node_json(output, state) for output in call.outputs],
            }
        )
    return {
        "jobs": [
            {
                "label": label,
                "requested": [
                    binding.node.relative_path.as_posix() for binding in request
                ],
            }
            for label, _pipeline, request in combos
        ],
        "calls": calls,
    }


def _issue(code: str, severity: str, message: str, **extra) -> dict:
    """Build one doctor finding while omitting absent optional fields."""
    issue = {"code": code, "severity": severity, "message": message}
    issue.update({k: v for k, v in extra.items() if v is not None})
    return issue


def _doctor_payload(args) -> dict:
    """Run CLI preflight checks and return structured doctor findings."""
    nodes_dir, results_dir = _resolve_roots(args)
    issues = _option_issues(args)
    try:
        _dag, combos, _forced = _build_dag_from_jobs(args, nodes_dir=nodes_dir)
    except SystemExit as exc:
        issues.append(_build_failure_issue(exc))
        return {"ok": False, "issues": issues}
    except Exception as exc:
        issues.append(_issue("NF_CONFIG_PARSE_FAILED", "error", str(exc)))
        return {"ok": False, "issues": issues}

    issues += _multiple_label_issues(combos)
    try:
        _validate_result_paths(results_dir, combos)
    except ValueError as exc:
        issues.append(
            _issue(
                "NF_RESULT_PATH_INVALID",
                "error",
                str(exc),
                suggestion="Shorten the job name, Pipeline label, or results root.",
            )
        )
    issues += _unwritable_root_issues(
        ((nodes_dir, "nodes_dir"), (results_dir, "results_dir"))
    )
    issues += _lock_issues(nodes_dir)
    return {"ok": not any(i["severity"] == "error" for i in issues), "issues": issues}


def _option_issues(args) -> list[dict]:
    """Check --shellpath and resource caps without building any jobs."""
    issues = []
    try:
        _normalize_arg_shellpath(args)
    except SystemExit as exc:
        issues.append(
            _issue(
                "NF_SHELLPATH_INVALID",
                "error",
                str(exc).removeprefix("error: "),
                suggestion="Use an existing executable shell path or omit --shellpath.",
            )
        )
    try:
        _parse_resource_caps(args)
    except (Exception, SystemExit) as exc:
        issues.append(
            _issue(
                "NF_RESOURCE_INVALID",
                "error",
                str(exc).removeprefix("error: "),
                suggestion="Use integer resource caps or supported SI/binary suffixes.",
            )
        )
    return issues


def _build_failure_issue(exc: SystemExit) -> dict:
    """Classify a job-compilation failure into a doctor issue code."""
    message = str(exc).removeprefix("error: ")
    code = "NF_PIPELINE_IMPORT_FAILED"
    if "has no '.pipeline'" in message:
        code = "NF_CONFIG_MISSING_PIPELINE"
    elif "request labels not found" in message:
        code = "NF_REQUEST_LABEL_NOT_FOUND"
    elif "validation" in message and "failed" in message:
        code = "NF_VALIDATION_FAILED"
    return _issue(code, "error", message)


def _multiple_label_issues(combos: list[_Combo]) -> list[dict]:
    """Report nodes that one job's Pipeline labels more than once."""
    issues = []
    for job_label, pipeline, _request in combos:
        for node in pipeline.nodes:
            labels = pipeline.labels_for(node)
            if len(labels) > 1:
                issues.append(
                    _issue(
                        "NF_MULTIPLE_LABELS",
                        "info",
                        f"job {job_label!r}: Pipeline labels {labels!r} "
                        "refer to the same node",
                        job=job_label,
                        labels=list(labels),
                        path=node.relative_path.as_posix(),
                    )
                )
    return issues


def _unwritable_root_issues(roots) -> list[dict]:
    """Create each root and probe it with a temporary file write."""
    issues = []
    for directory, label in roots:
        try:
            directory.mkdir(parents=True, exist_ok=True)
            probe = directory / ".necroflow-doctor-write-test"
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
        except OSError as exc:
            issues.append(
                _issue(
                    "NF_OUTPUT_ROOT_NOT_WRITABLE",
                    "error",
                    f"{label} is not writable: {directory}: {exc}",
                    path=str(directory),
                )
            )
    return issues


def _lock_issues(nodes_dir: Path) -> list[dict]:
    """Report a node store whose lock another process currently holds."""
    lock_path = nodes_dir / ".rip" / "necroflow.lock"
    if not lock_path.exists():
        return []
    try:
        with open(lock_path, "a") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fh, fcntl.LOCK_UN)
    except OSError:
        return [
            _issue(
                "NF_NODESTORE_LOCKED",
                "error",
                f"node store is locked: {nodes_dir}",
                path=str(lock_path),
            )
        ]
    return []


def _run(args) -> None:
    """Build, execute, and materialize all jobs requested by the run command."""
    _logger.setup()
    nodes_dir, results_dir = _resolve_roots(args)
    reporter = _load_reporter(args.reporter) if args.reporter else None
    dag, combos, forced_stale_call_keys = _build_dag_from_jobs(
        args, nodes_dir=nodes_dir
    )
    _preflight_result_paths(results_dir, combos)
    if args.preflight:
        _run_preflight(args, dag, forced_stale_call_keys)
        return
    # One wrapper for planning, output, and manifest hashes, so its total is
    # the invocation's hashing time.
    hasher = TimedHasher(_load_hasher(args.hasher))
    resource_caps = _parse_resource_caps(args)
    job_tomls = {
        job_config.label: job_config.job_toml()
        for job_path in args.jobs
        for job_config in _job_configs(args, Path(job_path))
    }
    started = time.perf_counter()

    def materialize(report):
        # Runs after every call has finished, so it may use the whole cap.
        successful_calls = {
            key for key, event in report.items() if event.state == "up_to_date"
        }
        successful_combos = [
            (
                label,
                pipeline,
                [
                    binding
                    for binding in request
                    if binding.node.rule_call.relative_path.as_posix()
                    in successful_calls
                ],
            )
            for label, pipeline, request in combos
        ]
        _materialize_results(
            results_dir,
            successful_combos,
            hasher=hasher,
            threads=resource_caps["threads"],
        )
        invocation = {
            "wall_seconds": time.perf_counter() - started,
            "hash_seconds": hasher.seconds,
        }
        _write_execution_summaries(
            results_dir, combos, report, invocation, reporter=reporter
        )
        _write_job_tomls(results_dir, job_tomls)

    dag.run(
        resource_caps=resource_caps,
        hasher=hasher,
        scheduler=_load_scheduler(args.scheduler),
        keep_going=args.keep_going,
        autoclean=args.autoclean,
        dry_run=args.dry_run,
        forced_stale_call_keys=forced_stale_call_keys,
        on_complete=None if args.dry_run else materialize,
    )


def _run_preflight(args, dag, forced_stale_call_keys) -> None:
    """Report what calls that would run still need, then exit without running."""
    thread_cap = _parse_resource_caps(args)["threads"]
    dag.bind_thread_cap(thread_cap)
    # Like explain: no lock, no writes, never reads whole outputs.
    plan = plan_execution(
        dag,
        forced_stale_call_keys=forced_stale_call_keys,
        hasher=_load_hasher(args.hasher),
        hash_threads=thread_cap,
        hash_untrusted_parents=False,
    )
    findings = check_ready(plan)
    for finding in findings:
        print(f"{finding['severity']}: {finding['code']}: {finding['message']}")
    if not findings:
        print("preflight: ok")
    if any(finding["severity"] == "error" for finding in findings):
        raise SystemExit(1)


def _graph(args) -> None:
    """Render the requested DAG as TGF, DOT, or JSON."""
    nodes_dir, _results_dir = _resolve_roots(args)
    dag, combos, _forced_stale_call_keys = _build_dag_from_jobs(
        args, nodes_dir=nodes_dir
    )
    if args.json:
        _emit_json(_graph_payload(dag, combos))
        return
    rendered = dag.to_dot() if args.dot else str(dag)
    if args.output:
        Path(args.output).write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


def _outputs(args) -> None:
    """Print requested node-store and result paths without executing."""
    nodes_dir, results_dir = _resolve_roots(args)
    dag, combos, _forced_stale_call_keys = _build_dag_from_jobs(
        args, nodes_dir=nodes_dir
    )
    _preflight_result_paths(results_dir, combos)
    if args.json:
        _emit_json(_outputs_payload(combos, results_dir=results_dir))
        return
    for label, pipeline, request in combos:
        print(f"[{label}]")
        for binding in request:
            node = binding.node
            key = binding.label
            rel = _result_relative_path(node, binding.label)
            result = results_dir / label / SNAPSHOT_TOKEN / rel
            print(f"{key}\tnode={node.path}\tresult={result}")


def _provenance(args) -> None:
    """Print stored provenance for one cached output."""
    path = Path(args.path)
    payload = _provenance_payload(path)
    if args.json:
        _emit_json(payload)
        return
    print(f"path = {path}")
    print(f"rule = {payload.get('rule', '')}")
    print(f"location = {payload.get('location', '')}")
    print(f"provenance_hash = {payload.get('provenance_hash', '')}")
    config = payload.get("config", {})
    if config:
        print("[config]")
        for k, v in config.items():
            print(f"{k} = {v!r}")
    execution = payload.get("execution", {})
    if execution:
        print("[execution]")
        for k, v in execution.items():
            print(f"{k} = {v!r}")


def _doctor(args) -> None:
    """Report preflight findings and fail when any finding is an error."""
    payload = _doctor_payload(args)
    if args.json:
        _emit_json(payload)
    else:
        if payload["issues"]:
            for issue in payload["issues"]:
                print(f"{issue['severity']}: {issue['code']}: {issue['message']}")
        else:
            print("doctor: ok")
    if not payload["ok"]:
        raise SystemExit(1)


def _explain(args) -> None:
    """Print why requested calls will run or remain cached."""
    payload = _explain_payload(args)
    if args.json:
        _emit_json(payload)
        return
    for call in payload["calls"]:
        print(call["rule"])
        print("  state:", call.get("state"))
        print("  will_run:", str(call.get("will_run")).lower())
        print("  key:", call["key"])
        print("  workdir:", call["workdir"])
        if call.get("resources"):
            resources = " ".join(
                f"{key}={value}" for key, value in call["resources"].items()
            )
            print(f"  resources: {resources}")
        for output in call["outputs"]:
            label = output.get("label") or output.get("output_name")
            print(f"  output: {label} -> {output.get('path')}")
        for reason in call.get("reasons", []):
            print("  reason:", reason["kind"])
            for name, change in reason.get("changes", {}).items():
                print(f"    {name}: {change['before']!r} -> {change['after']!r}")


def _guide(args) -> None:
    """Print the usage skill shipped with the installed package."""
    guide = resources.files("necroflow") / "skills" / "use-necroflow" / "SKILL.md"
    print(guide.read_text(encoding="utf-8"), end="")


def _init(args) -> None:
    """Copy the canonical starter project into the requested directory."""
    dest = Path(args.dir)
    if dest.exists() and any(dest.iterdir()) and not args.force:
        raise SystemExit(f"error: {dest} is not empty; pass --force to overwrite")
    dest.mkdir(parents=True, exist_ok=True)
    template = resources.files("necroflow") / "templates" / "canonical"
    with resources.as_file(template) as template_root:
        for item in template_root.iterdir():
            target = dest / item.name
            if item.is_dir():
                shutil.copytree(item, target, dirs_exist_ok=args.force)
            else:
                if target.exists() and not args.force:
                    raise SystemExit(
                        f"error: {target} exists; pass --force to overwrite"
                    )
                target.write_bytes(item.read_bytes())
    print(f"created {dest}")


def _covered_seconds(intervals: list[tuple[datetime, datetime]]) -> float:
    """Seconds covered by at least one interval; overlaps count once."""
    covered = 0.0
    reached = None
    for start, finish in sorted(intervals):
        if reached is not None:
            start = max(start, reached)
        if finish > start:
            covered += (finish - start).total_seconds()
        reached = finish if reached is None else max(reached, finish)
    return covered


def _write_execution_summaries(
    results_dir: Path,
    combos: list[_Combo],
    report,
    invocation: dict[str, float],
    *,
    reporter: Callable | None = None,
) -> None:
    """Write per-job execution reports containing only requested call closures.

    `invocation` holds whole-run figures shared by every job in this run.
    """
    if report is None:
        return
    for label, pipeline, request in combos:
        data = tomlkit.document()
        rules_array = tomlkit.aot()
        wanted = ancestor_call_keys(binding.node.rule_call for binding in request)
        calls = [call for key, call in pipeline.dag.calls.items() if key in wanted]
        cumulative_duration = 0.0
        command_intervals = []
        for call in calls:
            event = report.get(call.relative_path.as_posix())
            if event is None:
                continue
            interval = event.interval()
            if interval is not None:
                cumulative_duration += event.duration_seconds()
                command_intervals.append(interval)
            rules_array.append(_call_summary_table(call, event, pipeline))
        data["cumulative_duration_seconds"] = cumulative_duration
        data["command_wall_seconds"] = _covered_seconds(command_intervals)
        invocation_table = tomlkit.table()
        invocation_table.update(invocation)
        data["invocation"] = invocation_table
        data["rules"] = rules_array
        # Results were published first, so a snapshot exists; an unchanged run
        # published nothing and its summary replaces the newest snapshot's.
        summary = _newest_snapshot(results_dir / label) / "execution.toml"
        summary.write_text(tomlkit.dumps(data), encoding="utf-8")
        if reporter is not None:
            reporter(label, data.unwrap())


def _write_job_tomls(results_dir: Path, job_tomls: dict[str, str]) -> None:
    """Save each job's final config as ``<job>.toml`` in its newest snapshot.

    Run from the project folder, that file rebuilds the same job, publishing
    into the same job folder. Like ``execution.toml``, it replaces the newest
    snapshot's copy when the run published nothing new.
    """
    for label, text in job_tomls.items():
        (_newest_snapshot(results_dir / label) / f"{label}.toml").write_text(
            text, encoding="utf-8"
        )


def _call_summary_table(call, event, pipeline: Pipeline):
    """Return one call's ``[[rules]]`` entry with its labelled outputs."""
    table = tomlkit.table()
    table.update({"key": event.call_key, "name": event.rule, **event.status_fields()})
    outputs = tomlkit.aot()
    for node in call.outputs:
        output = tomlkit.table()
        output["key"] = node.relative_path.as_posix()
        output["name"] = node.output_name
        output["path"] = str(node.path)
        labels = pipeline.labels_for(node)
        if labels:
            output["labels"] = labels
        outputs.append(output)
    table["outputs"] = outputs
    return table


def _prune_empty_dirs(path: Path, stop: Path) -> None:
    """Remove empty ancestors from path up to but excluding stop."""
    while path != stop and path.is_dir():
        try:
            path.rmdir()
        except OSError:
            return
        path = path.parent


def _owned_result_paths(combo_dir: Path) -> set[Path]:
    """Read and validate result paths owned by the prior manifest."""
    manifest = combo_dir / "manifest.toml"
    if not manifest.exists():
        return set()
    try:
        doc = tomllib.loads(manifest.read_text(encoding="utf-8"))
        values = doc.get("outputs", {}).values()
        relative_paths = [
            value.get("path") if isinstance(value, dict) else value for value in values
        ]
        if any(not isinstance(value, str) for value in relative_paths):
            raise TypeError("output path must be a string")
    except Exception as exc:
        raise ValueError(f"cannot read result manifest {manifest}: {exc}") from exc

    paths = set()
    for relative in relative_paths:
        rel = Path(relative)
        if relative == "" or rel == Path(".") or rel.is_absolute() or ".." in rel.parts:
            raise ValueError(f"unsafe result path in {manifest}: {relative!r}")
        paths.add(combo_dir / rel)
    return paths


def _clear_generated_results(combo_dir: Path, paths: set[Path]) -> None:
    """Delete previously managed results and newly empty label directories."""
    for path in sorted(paths, key=lambda p: len(p.parts), reverse=True):
        parent = path.parent
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)
        _prune_empty_dirs(parent, combo_dir)


def _copy_result(source: Path, destination: Path) -> None:
    """Copy one result, avoiding source permissions and ACLs on Linux."""
    if sys.platform == "darwin":
        command = ["cp", "-a", "-c"]
    else:
        command = [
            "cp",
            "-R",
            "-P",
            "--preserve=links,timestamps",
            "--reflink=auto",
            "--",
        ]
    command.extend((str(source), str(destination)))
    subprocess.run(command, check=True)


def _materialize_results(
    results_dir: Path,
    combos: list[_Combo],
    *,
    hasher: Hasher | None = None,
    threads: int = 1,
) -> None:
    """Publish each job's requested outputs as a new snapshot, unless unchanged.

    A snapshot is a folder of copied outputs and their manifest, built hidden
    and then renamed into place, so a failed copy leaves no partial snapshot.
    When the outputs match the newest snapshot's manifest, nothing is published.
    """
    _validate_result_paths(results_dir, combos)
    hasher = load_hasher(hasher)
    for label, _pipeline, requested_outputs in combos:
        combo_dir = results_dir / label
        combo_dir.mkdir(parents=True, exist_ok=True)
        published = [
            (binding, _result_relative_path(binding.node, binding.label))
            for binding in requested_outputs
            if binding.node.path is not None and binding.node.path.exists()
        ]
        manifest_outputs = {
            binding.label: {
                "path": relative.as_posix(),
                "origin_node_key": binding.node.relative_path.as_posix(),
                "content_hash": tagged_hash(hasher, binding.node.path, threads),
            }
            for binding, relative in published
        }
        if manifest_outputs == _newest_manifest_outputs(combo_dir):
            continue
        # Results published before snapshots sat directly in the job folder.
        legacy_paths = _owned_result_paths(combo_dir)
        staging = combo_dir / f".snapshot.necroflow-{secrets.token_hex(8)}"
        try:
            staging.mkdir()
            for binding, relative in published:
                _publish_result(binding.node.path, staging, relative)
            _write_manifest(staging, manifest_outputs)
            _claim_snapshot_name(combo_dir, staging)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
        if (combo_dir / "manifest.toml").exists():
            _clear_legacy_results(combo_dir, legacy_paths)


def _publish_result(source: Path, staging: Path, relative: Path) -> None:
    """Copy one result into a snapshot being built."""
    destination = staging / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        _copy_result(source, destination)
    except (OSError, subprocess.CalledProcessError) as exc:
        exc.add_note(
            f"Result publication failed for {relative.as_posix()} in "
            f"{staging.parent}. Completed nodes remain cached."
        )
        raise


def _snapshot_order(name: str) -> tuple[datetime, int] | None:
    """Sort key of a snapshot folder name, or None for any other name.

    Names are a UTC time, plus ``-N`` when several snapshots share a second.
    """
    stamp, _, suffix = name.partition("Z")
    if suffix and not (suffix.startswith("-") and suffix[1:].isdigit()):
        return None
    try:
        created = datetime.strptime(stamp + "Z", _SNAPSHOT_TIME_FORMAT)
    except ValueError:
        return None
    return created, int(suffix[1:]) if suffix else 1


def _newest_snapshot(combo_dir: Path) -> Path | None:
    """Return a job's newest snapshot folder, or None without one."""
    try:
        entries = list(combo_dir.iterdir())
    except FileNotFoundError:
        return None
    snapshots = [
        (order, entry)
        for entry in entries
        if entry.is_dir() and (order := _snapshot_order(entry.name)) is not None
    ]
    return max(snapshots)[1] if snapshots else None


def _newest_manifest_outputs(combo_dir: Path) -> dict | None:
    """Return the newest snapshot's manifest outputs, or None without one."""
    snapshot = _newest_snapshot(combo_dir)
    if snapshot is None:
        return None
    try:
        text = (snapshot / "manifest.toml").read_text(encoding="utf-8")
        return tomllib.loads(text).get("outputs")
    except (OSError, tomllib.TOMLDecodeError):
        return None


def _claim_snapshot_name(combo_dir: Path, staging: Path) -> Path:
    """Rename a built snapshot to the current UTC time, suffixed if taken."""
    stamp = datetime.now(UTC).strftime(_SNAPSHOT_TIME_FORMAT)
    snapshot = combo_dir / stamp
    suffix = 1
    while snapshot.exists() or snapshot.is_symlink():
        suffix += 1
        snapshot = combo_dir / f"{stamp}-{suffix}"
    staging.rename(snapshot)
    return snapshot


def _clear_legacy_results(combo_dir: Path, paths: set[Path]) -> None:
    """Delete results published before snapshots, directly in the job folder."""
    _clear_generated_results(combo_dir, paths)
    (combo_dir / "manifest.toml").unlink(missing_ok=True)
    (combo_dir / "execution.toml").unlink(missing_ok=True)


def _write_manifest(combo_dir: Path, manifest_outputs) -> None:
    """Atomically replace a job's ``manifest.toml``."""
    manifest = tomlkit.document()
    manifest["outputs"] = manifest_outputs
    manifest_temporary = combo_dir / ".manifest.toml.necroflow"
    manifest_temporary.write_text(tomlkit.dumps(manifest), encoding="utf-8")
    os.replace(manifest_temporary, combo_dir / "manifest.toml")


def _add_run_options(parser) -> None:
    """Add shared job-building and execution options to a subcommand parser."""
    parser.add_argument(
        "--resources", type=Path, help="TOML resource overrides keyed by rule name."
    )
    parser.add_argument(
        "jobs",
        nargs="+",
        metavar="JOB.toml",
        help="Job TOML file(s). Each defines a pipeline, optional request, and config params.",
    )
    parser.add_argument(
        "--patch",
        action="append",
        default=[],
        dest="patches",
        metavar="PATCH.toml",
        help="TOML merged over every job before grid expansion; patch keys win, "
        "and x replaces x__grid or vice versa. Repeatable, applied in order.",
    )
    parser.add_argument(
        "--config",
        action="append",
        default=[],
        dest="config_settings",
        metavar="KEY=VALUE",
        help="Set one config value in every job, as Snakemake's --config does. "
        "Dotted keys reach nested tables; VALUE is read as TOML, else as a "
        "string; tables belong in --patch. Repeatable; applied after --patch files.",
    )
    parser.add_argument(
        "--configtable",
        default=None,
        type=Path,
        metavar="TABLE.csv|TABLE.tsv",
        help="One job per row for every job given. Columns are dotted job keys "
        "that must exist (metadata keys may be added); cells are read like "
        "--config values and must not be empty. An 'id' column names rows; "
        "otherwise row+1, row+2, ... Applied after --patch, before --config.",
    )
    parser.add_argument(
        "--pipeline",
        default=None,
        metavar="PATH.py:FUNCTION",
        help="Workflow for every job, taking precedence over each job's '.pipeline'.",
    )
    parser.add_argument(
        "--request",
        action="append",
        default=None,
        dest="requests",
        metavar="LABEL",
        help="Pipeline label to request in every job, taking precedence over "
        "each job's '.requests'. Repeatable.",
    )
    parser.add_argument(
        "--nodes-dir",
        default=None,
        type=Path,
        metavar="DIR",
        help="Directory for hashed node outputs (default: nodes).",
    )
    parser.add_argument(
        "--results-dir",
        default=None,
        type=Path,
        metavar="DIR",
        help="Directory for per-job copied outputs (default: results).",
    )
    parser.add_argument(
        "-c",
        dest="cores",
        default="all",
        metavar="N|all",
        help="Thread cap: integer or 'all' (default: all available CPUs). E.g. -c16 or -call.",
    )
    parser.add_argument(
        "--constraint",
        action="append",
        default=[],
        dest="constraints",
        metavar="KEY=VALUE",
        help="Resource cap, e.g. --constraint ram=300Mi. Repeatable. Overrides -c for threads.",
    )
    parser.add_argument(
        "--hasher",
        default=DEFAULT_HASHER,
        metavar="NAME|PATH.py:CLASS",
        help=(
            "Output content hasher: blake3 (default), sha256, or a local Python "
            "class. Switching hashers makes every consumer rerun once."
        ),
    )
    parser.add_argument(
        "--keep-going",
        "-k",
        action="store_true",
        help="Continue past failures and collect all errors at the end.",
    )
    parser.add_argument(
        "--autoclean",
        action="store_true",
        help="Delete orphan outputs before execution and intermediates as soon as they are no longer needed.",
    )
    parser.add_argument(
        "--dry-run",
        "-n",
        action="store_true",
        dest="dry_run",
        help="Show what would run without executing anything.",
    )
    parser.add_argument(
        "--preflight",
        action="store_true",
        help="Check that calls which would run have their external inputs, "
        "programs, and Docker available, then exit without running anything.",
    )
    parser.add_argument(
        "--invalidate",
        action="append",
        default=[],
        metavar="LABEL",
        help="Force an already-requested pipeline label to rerun. Repeatable.",
    )
    parser.add_argument(
        "--reap",
        action="append",
        default=[],
        metavar="NAME",
        help="Force labels from NAME in reap.toml to rerun. Repeatable.",
    )
    parser.add_argument(
        "--reap-file",
        default=Path("reap.toml"),
        type=Path,
        metavar="PATH",
        help="TOML file containing named invalidation label sets (default: reap.toml).",
    )
    parser.add_argument(
        "--validation",
        action="append",
        default=[],
        metavar="PATH.py:FUNCTION",
        help="Validate each expanded job config with a Python callable. Repeatable.",
    )
    parser.add_argument(
        "--shellpath",
        default=None,
        metavar="PATH",
        help="Executable shell path for string commands, e.g. /bin/bash. Defaults to Python's system shell behavior.",
    )
    parser.add_argument(
        "--long-names",
        action="store_true",
        help="Use full nested parameter names in generated job/result labels "
        "instead of the default shortened, deduplicated form.",
    )


def _build_parser() -> argparse.ArgumentParser:
    """Construct the complete necroflow command-line parser."""
    parser = argparse.ArgumentParser(
        prog="necroflow",
        description="Run necroflow pipelines from job TOML files.",
    )
    subparsers = parser.add_subparsers(dest="command")

    guide_parser = subparsers.add_parser(
        "guide", help="Print the packaged pipeline usage skill"
    )
    guide_parser.set_defaults(func=_guide)

    init_parser = subparsers.add_parser(
        "init", help="Create a starter necroflow project"
    )
    init_parser.add_argument(
        "dir", nargs="?", default=".", help="Directory to create or populate"
    )
    init_parser.add_argument(
        "--force", action="store_true", help="Overwrite existing template files"
    )
    init_parser.set_defaults(func=_init)

    graph_parser = subparsers.add_parser(
        "graph", help="Render a DAG without executing it"
    )
    _add_run_options(graph_parser)
    graph_parser.add_argument(
        "--output", help="Write graph text to a file instead of stdout"
    )
    graph_format = graph_parser.add_mutually_exclusive_group()
    graph_format.add_argument(
        "--json", action="store_true", help="Write JSON to stdout"
    )
    graph_format.add_argument(
        "--dot",
        action="store_true",
        help="Write Graphviz DOT text instead of TGF, e.g. pipe to `dot -Tsvg`",
    )
    graph_parser.set_defaults(func=_graph)

    outputs_parser = subparsers.add_parser(
        "outputs", help="List requested output paths without executing"
    )
    _add_run_options(outputs_parser)
    outputs_parser.add_argument(
        "--json", action="store_true", help="Write JSON to stdout"
    )
    outputs_parser.set_defaults(func=_outputs)

    provenance_parser = subparsers.add_parser(
        "provenance", help="Show stored provenance for an output path"
    )
    provenance_parser.add_argument("path", help="Path to a cached output file")
    provenance_parser.add_argument(
        "--json", action="store_true", help="Write JSON to stdout"
    )
    provenance_parser.set_defaults(func=_provenance)

    doctor_parser = subparsers.add_parser(
        "doctor", help="Check whether job TOMLs are runnable"
    )
    _add_run_options(doctor_parser)
    doctor_parser.add_argument(
        "--json", action="store_true", help="Write JSON to stdout"
    )
    doctor_parser.set_defaults(func=_doctor)

    explain_parser = subparsers.add_parser(
        "explain", help="Explain what would run and why"
    )
    _add_run_options(explain_parser)
    explain_parser.add_argument(
        "--json", action="store_true", help="Write JSON to stdout"
    )
    explain_parser.add_argument(
        "--node", metavar="LABEL", help="Show one pipeline label"
    )
    explain_parser.set_defaults(func=_explain)

    run_parser = subparsers.add_parser("run", help="Run job TOML files")
    _add_run_options(run_parser)
    run_parser.add_argument(
        "--scheduler",
        default="fifo",
        metavar="NAME|PATH.py:FUNCTION",
        help="Scheduling policy: fifo (default) or a local Python callable.",
    )
    run_parser.add_argument(
        "--reporter",
        metavar="PATH.py:FUNCTION",
        help="Call a local Python function with (job_label, execution_summary) after each job.",
    )
    run_parser.set_defaults(func=_run)
    return parser


def main(argv=None) -> None:
    argv = list(argv) if argv is not None else None
    commands = {
        "guide",
        "init",
        "graph",
        "outputs",
        "provenance",
        "doctor",
        "explain",
        "run",
    }
    if argv and argv[0] not in commands:
        argv = ["run", *argv]
    elif argv is None:
        if len(sys.argv) > 1 and sys.argv[1] not in commands:
            argv = ["run", *sys.argv[1:]]
    parser = _build_parser()
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return
    args.func(args)


if __name__ == "__main__":
    main()
