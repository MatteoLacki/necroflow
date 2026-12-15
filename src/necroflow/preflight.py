"""Readiness checks for ``necroflow run --preflight``.

Preflight looks only at calls that would run and checks what they need from
outside the node store: external files linked by ``symlink(...)``, programs
tagged ``{tool:NAME}`` in their commands, and container runtimes and images.
Untagged programs are
not checked. It runs no commands and writes nothing.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from string import Formatter

from necroflow.containers import split_prefix
from necroflow.planning import ExecutionPlan, Verdict
from necroflow.rule_call import RuleCall


def tagged_tools(template: str) -> tuple[str, ...]:
    """Return the programs tagged ``{tool:NAME}`` in a command template, in order."""
    return tuple(
        dict.fromkeys(
            spec
            for _literal, field, spec, _conversion in Formatter().parse(template)
            if field == "tool" and spec
        )
    )


def _program_found(program: str, which: Callable[[str], str | None]) -> bool:
    if "/" in program:
        path = Path(program)
        return path.is_file() and os.access(path, os.X_OK)
    return which(program) is not None


def _container_image_local(runtime: str, image: str) -> bool:
    result = subprocess.run(
        [runtime, "image", "inspect", image],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


def _will_run(plan: ExecutionPlan, call: RuleCall) -> bool:
    """Missing, stale, undecided, or waiting on a parent: anything but cached."""
    return plan.verdicts.get(call.relative_path) is not Verdict.UP_TO_DATE


def _finding(code: str, severity: str, message: str) -> dict:
    return {"code": code, "severity": severity, "message": message}


def _used_by(rules: set[str]) -> str:
    return f"used by {', '.join(sorted(rules))}"


def check_ready(
    plan: ExecutionPlan,
    *,
    which: Callable[[str], str | None] = shutil.which,
    container_image_local: Callable[[str, str], bool] = _container_image_local,
) -> list[dict]:
    """Return readiness findings for every call in ``plan`` that would run.

    Each distinct template is parsed once and each distinct program, path,
    runtime, and container image is checked once, so loops over many samples
    stay cheap.
    """
    template_tools: dict[str, tuple[str, ...]] = {}
    program_found: dict[str, bool] = {}
    missing_programs: dict[str, set[str]] = {}
    missing_paths: dict[str, set[str]] = {}
    images: dict[tuple[str, str], set[str]] = {}

    for call in plan.active:
        if not _will_run(plan, call):
            continue
        rule_name = call.rule.__name__
        path_arg = getattr(call.rule, "external_path_arg", None)
        if path_arg is not None:
            path = str(call.config[path_arg])
            if not (os.path.exists(path) and os.access(path, os.R_OK)):
                missing_paths.setdefault(path, set()).add(rule_name)
        if not isinstance(call.command, str):
            continue
        container_input, body = split_prefix(call.command, call.rule.container_inputs)
        if container_input is not None:
            container = call.config[container_input]
            key = (container.runtime, container["image"])
            images.setdefault(key, set()).add(rule_name)
            continue  # its programs live in the image
        if body not in template_tools:
            template_tools[body] = tagged_tools(body)
        for program in template_tools[body]:
            if program not in program_found:
                program_found[program] = _program_found(program, which)
            if not program_found[program]:
                missing_programs.setdefault(program, set()).add(rule_name)

    findings = [
        _finding(
            "NF_EXTERNAL_INPUT_MISSING",
            "error",
            f"external input {path!r} does not exist or is not readable "
            f"({_used_by(rules)})",
        )
        for path, rules in missing_paths.items()
    ]
    findings += [
        _finding(
            "NF_EXECUTABLE_NOT_FOUND",
            "error",
            f"program {program!r} not found ({_used_by(rules)})",
        )
        for program, rules in missing_programs.items()
    ]
    runtime_rules: dict[str, set[str]] = {}
    for (runtime, _image), rules in images.items():
        runtime_rules.setdefault(runtime, set()).update(rules)
    missing_runtimes = {runtime for runtime in runtime_rules if which(runtime) is None}
    findings += [
        _finding(
            "NF_CONTAINER_RUNTIME_UNAVAILABLE",
            "error",
            f"{runtime} is not on PATH ({_used_by(rules)})",
        )
        for runtime, rules in runtime_rules.items()
        if runtime in missing_runtimes
    ]
    findings += [
        _finding(
            "NF_CONTAINER_IMAGE_NOT_LOCAL",
            "warning",
            f"{runtime} image {image!r} is not available locally; {runtime} run "
            f"will try to pull it ({_used_by(rules)})",
        )
        for (runtime, image), rules in images.items()
        if runtime not in missing_runtimes and not container_image_local(runtime, image)
    ]
    return findings
