"""Readiness checks for ``necroflow run --preflight``.

Preflight looks only at calls that would run and checks what they need from
outside the node store: external files linked by ``symlink(...)``, the
programs their commands start, and Docker. It runs no commands and writes
nothing.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from string import Formatter

from necroflow.containers import split_prefix
from necroflow.planning import ExecutionPlan, Verdict
from necroflow.rule_call import RuleCall

_ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=.*", re.DOTALL)

# Words a shell handles itself; a command starting with one of these says
# nothing about which program must be installed.
_SHELL_WORDS = frozenset(
    {
        "!",
        ".",
        ":",
        "[",
        "[[",
        "alias",
        "case",
        "cd",
        "command",
        "declare",
        "echo",
        "eval",
        "exec",
        "exit",
        "export",
        "false",
        "for",
        "function",
        "if",
        "printf",
        "pwd",
        "read",
        "return",
        "set",
        "shift",
        "source",
        "test",
        "time",
        "trap",
        "true",
        "type",
        "ulimit",
        "umask",
        "unset",
        "until",
        "wait",
        "while",
    }
)


def tools_in(template: str) -> tuple[tuple[str, ...], bool]:
    """Return the programs a command template needs, and whether they were tagged.

    ``{tool:NAME}`` tags win. Without tags, guess the first word of the
    command; the guess is ``False``-flagged because pipes, wrappers, and
    shell syntax can fool it.
    """
    tagged = tuple(
        dict.fromkeys(
            spec
            for _literal, field, spec, _conversion in Formatter().parse(template)
            if field == "tool" and spec
        )
    )
    if tagged:
        return tagged, True
    guess = _first_word(template)
    return ((guess,) if guess else ()), False


def _first_word(template: str) -> str | None:
    try:
        words = shlex.split(template)
    except ValueError:
        return None
    for word in words:
        if _ASSIGNMENT.fullmatch(word):
            continue  # VAR=value prefix
        if word in _SHELL_WORDS or word.startswith(("{", "(", "$", "<", ">")):
            return None
        return word
    return None


def _program_found(program: str, which: Callable[[str], str | None]) -> bool:
    if "/" in program:
        path = Path(program)
        return path.is_file() and os.access(path, os.X_OK)
    return which(program) is not None


def _docker_image_local(image: str) -> bool:
    result = subprocess.run(
        ["docker", "image", "inspect", image],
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


def check_ready(
    plan: ExecutionPlan,
    *,
    which: Callable[[str], str | None] = shutil.which,
    docker_image_local: Callable[[str], bool] = _docker_image_local,
) -> list[dict]:
    """Return readiness findings for every call in ``plan`` that would run.

    Each distinct template is parsed once and each distinct program, path,
    and Docker image is checked once, so loops over many samples stay cheap.
    """
    template_tools: dict[str, tuple[tuple[str, ...], bool]] = {}
    program_found: dict[str, bool] = {}
    # program -> (tagged by the user?, rule names using it)
    missing_programs: dict[str, tuple[bool, set[str]]] = {}
    missing_paths: dict[str, set[str]] = {}
    images: dict[str, set[str]] = {}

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
        container_input, body = split_prefix(call.command, call.rule.docker_inputs)
        if container_input is not None:
            images.setdefault(call.config[container_input]["image"], set()).add(
                rule_name
            )
            continue  # its programs live in the image
        if body not in template_tools:
            template_tools[body] = tools_in(body)
        programs, tagged = template_tools[body]
        for program in programs:
            if program not in program_found:
                program_found[program] = _program_found(program, which)
            if not program_found[program]:
                was_tagged, rules = missing_programs.setdefault(
                    program, (tagged, set())
                )
                missing_programs[program] = (was_tagged or tagged, rules | {rule_name})

    findings = [
        _finding(
            "NF_EXTERNAL_INPUT_MISSING",
            "error",
            f"external input {path!r} does not exist or is not readable "
            f"(used by {', '.join(sorted(rules))})",
        )
        for path, rules in missing_paths.items()
    ]
    for program, (tagged, rules) in missing_programs.items():
        how = "tagged with {tool:...}" if tagged else "guessed from the first word"
        findings.append(
            _finding(
                "NF_EXECUTABLE_NOT_FOUND",
                "error" if tagged else "warning",
                f"program {program!r} not found ({how}; used by "
                f"{', '.join(sorted(rules))})",
            )
        )
    if images:
        if which("docker") is None:
            findings.append(
                _finding(
                    "NF_DOCKER_UNAVAILABLE",
                    "error",
                    "docker is not on PATH but "
                    f"{', '.join(sorted(set().union(*images.values())))} run in Docker",
                )
            )
        else:
            for image, rules in images.items():
                if not docker_image_local(image):
                    findings.append(
                        _finding(
                            "NF_DOCKER_IMAGE_NOT_LOCAL",
                            "warning",
                            f"Docker image {image!r} is not available locally; "
                            f"docker run will try to pull it "
                            f"(used by {', '.join(sorted(rules))})",
                        )
                    )
    return findings
