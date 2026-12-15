from __future__ import annotations

import copy
import datetime
import hashlib
import inspect
import os
import shlex
import shutil
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TYPE_CHECKING

import tomlkit

from necroflow.containers import CONTAINER_POLICY, Container, split_prefix
from necroflow.contexts import NamedValues
from necroflow.hashers import OutputHashes, load_hasher
from necroflow.fingerprints import (
    IDENTITY_FORMAT,
    PROVENANCE_HASH_DOMAIN,
    canonical_bytes,
)

if TYPE_CHECKING:
    from necroflow.nodes import Node
    from necroflow.construction import Executable


# Stands in for the node-store root in a recorded recipe's template.
NODES_TOKEN = "<nodes>"

# What `subprocess` runs a `shell=True` command with when no shellpath is given.
SUBPROCESS_DEFAULT_SHELL = "/bin/sh"


def ancestor_call_keys(calls: Iterable[RuleCall]) -> set[Path]:
    """Return the keys of `calls` and of every call they transitively consume."""
    keys: set[Path] = set()
    frontier = list(calls)
    while frontier:
        call = frontier.pop()
        if call.relative_path not in keys:
            keys.add(call.relative_path)
            frontier.extend(call.parent_calls)
    return keys


def provenance_config(record: Mapping) -> dict:
    """Decode null placeholders in a parsed dependencies document."""
    config = record.get("config", {})
    # TOML containers cannot hold None; unwrap before restoring null values.
    if hasattr(config, "unwrap"):
        config = config.unwrap()
    for path in record.get("config_null_paths", []):
        target = config
        for component in path[:-1]:
            target = target[component]
        target[path[-1]] = None
    return config


def _encode_config(config: Mapping) -> tuple[dict, list[list[str | int]]]:
    """Represent nulls separately, retaining unambiguous mapping/array paths."""
    null_paths = []

    def encode(value, path):
        if value is None:
            null_paths.append(path)
            return ""
        if isinstance(value, Mapping):
            return {key: encode(item, [*path, key]) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [encode(item, [*path, index]) for index, item in enumerate(value)]
        return value

    return encode(config, []), null_paths


_PLAIN_TOML_SCALARS = (
    str,
    bool,
    int,
    float,
    datetime.datetime,
    datetime.date,
    datetime.time,
)


def _plainly_toml(value: Any) -> bool:
    """Whether `value` holds only types any TOML writer serializes.

    Conservative: False sends the value to the real writer, which decides.
    """
    if isinstance(value, _PLAIN_TOML_SCALARS):
        return True
    if isinstance(value, list):
        return all(_plainly_toml(item) for item in value)
    if isinstance(value, dict):
        return all(
            isinstance(key, str) and _plainly_toml(item) for key, item in value.items()
        )
    return False


def _lineage(node: Node) -> dict[str, Any]:
    """Name a parent output by its call's provenance hash and output position."""
    outputs = list(node.rule_call.rule.outputs.specs)
    return {
        "provenance_hash": node.provenance_hash,
        "output": outputs.index(node.output_name),
    }


def _safe_path_component(value: str, *, kind: str) -> str:
    path = Path(value)
    if not value or path.is_absolute() or len(path.parts) != 1 or value in {".", ".."}:
        raise ValueError(f"{kind} must be one relative path component: {value!r}")
    return value


class _ShellArguments:
    """Render a tuple of paths as independently quoted shell arguments."""

    def __init__(self, values: tuple[Path, ...]):
        self.values = values

    @staticmethod
    def parse_spec(spec: str) -> tuple[str, str]:
        if not spec:
            return "args", ""
        if ",flag=" in spec or ",sep=" in spec:
            raise ValueError("flag= and sep= cannot be combined")
        if spec.startswith("flag="):
            flag = spec[5:]
            if not flag.startswith("-") or any(c.isspace() for c in flag):
                raise ValueError("flag= requires one nonempty flag, e.g. flag=-f")
            return "flag", flag
        if spec.startswith("sep=") and spec[4:]:
            return "sep", spec[4:]
        raise ValueError(f"invalid tuple format {spec!r}; use flag=-f or sep=,")

    def __format__(self, spec: str) -> str:
        mode, value = self.parse_spec(spec)
        if mode == "sep":
            return shlex.quote(value.join(str(item) for item in self.values))
        paths = [shlex.quote(str(item)) for item in self.values]
        if mode == "flag":
            return " ".join(f"{shlex.quote(value)} {path}" for path in paths)
        return " ".join(paths)

    def __str__(self) -> str:
        return format(self, "")


class _ConstraintFormatter:
    def __init__(self, constraints: dict[str, Any]):
        self.constraints = constraints

    def __format__(self, name: str) -> str:
        if not name:
            raise ValueError(
                "constraint placeholder requires a name, e.g. {constraint:threads}"
            )
        try:
            return str(self.constraints[name])
        except KeyError as exc:
            raise KeyError(f"unknown constraint placeholder: {name}") from exc


class _ToolFormatter:
    """Render ``{tool:NAME}`` as the shell-quoted program name.

    The tag also declares the program for ``run --preflight``.
    """

    def __format__(self, program: str) -> str:
        if not program:
            raise ValueError(
                "tool placeholder requires a program, e.g. {tool:samtools}"
            )
        return shlex.quote(program)


def _quote_command_substitution(value: Any) -> Any:
    if isinstance(value, (_ConstraintFormatter, _ToolFormatter)):
        return value
    if isinstance(value, _ShellArguments):
        return value
    return shlex.quote(str(value))


@dataclass
class RuleCall:
    """One concrete invocation shared by all of its output Nodes."""

    dag: Any
    rule: Any
    inputs: NamedValues[Node | tuple[Node, ...]]
    input_values: NamedValues[Any]
    config: dict[str, Any]
    command: str | Executable | None
    shellpath: str | None = None
    output_nodes: dict[str, Node] = field(default_factory=dict)
    resource_requests: dict[str, Any] | None = None
    parents: list[Node] = field(init=False)
    parent_calls: list[RuleCall] = field(init=False)
    provenance_hash: str = field(init=False)
    relative_path: Path = field(init=False)
    # (selected Container input or None, command body), cached after first use.
    _realized: tuple[str | None, str] | None = None
    _thread_cap: int | None = None
    # Fixed once constructed; normalizing it through TOML is not cheap.
    _recipe: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.resource_requests is None:
            self.resource_requests = dict(self.rule.constraints)
        # Cached once: read in hot graph-traversal loops via
        # Node.parents, so this must not become a rebuild-per-access property.
        self.parents = [
            item
            for value in self.inputs.values()
            for item in (value if isinstance(value, tuple) else (value,))
        ]
        seen: set[Path] = set()
        self.parent_calls = []
        for parent in self.parents:
            parent_call = parent.rule_call
            if parent_call.relative_path in seen:
                continue
            seen.add(parent_call.relative_path)
            self.parent_calls.append(parent_call)
        self.provenance_hash = self.compute_provenance_hash()
        rule_component = _safe_path_component(self.rule.__name__, kind="rule name")
        self.relative_path = Path(rule_component) / self.provenance_hash

    def _positional_arguments(self) -> list[dict[str, Any]]:
        """Return every argument in declaration order, without parameter names.

        Positional inputs come first, then keyword inputs, defaults already
        filled in. A parent is named by its lineage, so renaming a parameter or
        changing a default that no call uses leaves the provenance hash alone.
        """
        arguments: list[dict[str, Any]] = []
        for name, _contract in self.rule._pos_inputs:
            if name in self.inputs:
                value = self.inputs[name]
                if isinstance(value, tuple):
                    arguments.append({"parents": [_lineage(item) for item in value]})
                else:
                    arguments.append({"parent": _lineage(value)})
            elif name in self.input_values:
                arguments.append({"value": self.input_values[name]})
            else:
                arguments.append({"absent": True})
        arguments.extend({"value": self.config[name]} for name in self.rule._kw_inputs)
        return arguments

    def _positional_input_order(self) -> list[str]:
        """Return declaration-visible positional input names in declaration order."""
        return [
            name
            for name in self.rule.inputs.specs
            if name in self.inputs or name in self.input_values
        ]

    def compute_provenance_hash(self) -> str:
        """Hash the rule name and location, the arguments, and parent lineage.

        Nothing from the rule's implementation enters: a changed template,
        shell, or container policy is a changed recipe, which reruns the call
        in this same provenance folder.
        """
        identity = {
            "domain": PROVENANCE_HASH_DOMAIN,
            "rule": self.rule.__name__,
            "location": self.rule.location,
            "arguments": self._positional_arguments(),
        }
        return hashlib.sha256(canonical_bytes(identity, path="provenance")).hexdigest()

    def _constraints(self) -> dict[str, Any]:
        """Command-facing constraints: raw declared values, threads resolved."""
        values = dict(self.resource_requests)
        if values.get("threads", "all") == "all":
            values["threads"] = self.resources["threads"]
        return values

    @property
    def workdir(self) -> Path:
        return self.dag.nodes_dir / self.relative_path

    @property
    def metadata_dir(self) -> Path:
        return self.workdir / ".rip"

    @property
    def dependencies_file(self) -> Path:
        """The commit record: present only after the last attempt succeeded."""
        return self.metadata_dir / "dependencies.toml"

    def log_path(self) -> Path:
        """Return this call's captured job-output path."""
        return self.metadata_dir / "job.log"

    @property
    def container_input(self) -> str | None:
        """Return the Container input named by the command's `{name}:` prefix, if any."""
        if self.command is None:
            return None
        return self._realize()[0]

    @property
    def container(self) -> Container | None:
        """Return the Container settings selected by the resolved command, if any."""
        name = self.container_input
        return None if name is None else self.config[name]

    @property
    def is_committed(self) -> bool:
        """Whether the last attempt finished: its `dependencies.toml` exists.

        The record is removed when an attempt starts and written last on
        success, so a failed, interrupted or crashed attempt leaves none.
        """
        return self.dependencies_file.exists()

    @property
    def resources(self) -> dict[str, int | float]:
        """Numeric scheduler resources; `threads="all"` is the bound thread cap."""
        from necroflow.rules import default_thread_cap, parse_resource

        cap = default_thread_cap() if self._thread_cap is None else self._thread_cap
        result = {
            name: cap if name == "threads" and value == "all" else parse_resource(value)
            for name, value in self.resource_requests.items()
        }
        result.setdefault("threads", 1)
        return result

    def bind_thread_cap(self, cap: int) -> None:
        """Resolve an all-threads declaration for this execution."""
        if self.resource_requests.get("threads") == "all" and self._thread_cap != cap:
            self._thread_cap = cap
            self._realized = None

    def discard_commit(self) -> None:
        """Remove the commit record before an attempt touches any output."""
        self.metadata_dir.mkdir(parents=True, exist_ok=True)
        self.dependencies_file.unlink(missing_ok=True)

    def output_size_bytes(self) -> int:
        """Return total non-metadata file bytes in this call's workdir."""
        if not self.workdir.exists():
            return 0
        return sum(
            path.stat().st_size
            for path in self.workdir.rglob("*")
            if path.is_file() and ".rip" not in path.parts
        )

    def remove_workdir(self) -> bool:
        """Delete this call's workdir unless it is already absent."""
        if not self.workdir.exists():
            return False
        shutil.rmtree(self.workdir)
        return True

    def clear_outputs(self) -> None:
        """Delete any declared outputs left from a previous attempt or run.

        Identity (and so the workdir path) does not change when only a
        parent's bytes change, so a replay reuses its existing directory.
        Declared outputs are cleared before every command attempt so a
        replay never sees a prior output file or directory; other files
        written under `{workdir}` are left alone.
        """
        for output in self.outputs:
            path = output.path
            if path.is_symlink() or path.is_file():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path)

    def _accumulated_config(self, visited: dict[Path, dict] | None = None) -> dict:
        """Merge this call config over every ancestor config, nearest wins."""
        if visited is None:
            visited = {}
        cached = visited.get(self.relative_path)
        if cached is not None:
            return cached
        config = {}
        for parent in self.parent_calls:
            config.update(parent._accumulated_config(visited))
        config.update(self.config)
        visited[self.relative_path] = config
        return config

    def validate_dependencies(self) -> None:
        """Reject unserializable provenance before executing or clearing outputs.

        A record of plain types needs no trial serialization; anything else is
        dumped once here, so an error surfaces before outputs are cleared.
        """
        record = self._dependency_record([""] * len(self.parents))
        if _plainly_toml(record):
            return
        try:
            tomlkit.dumps(record)
        except Exception as exc:
            raise ValueError(
                f"Cannot serialize provenance for {self.relative_path}: {exc}"
            ) from exc

    def write_dependencies(self, hashes: OutputHashes | None = None) -> None:
        """Persist output hashes, then the commit record.

        `dependencies.toml` (lineage, consumed parent hashes, recipe,
        invalidator tokens) is written last: its presence is what marks the
        call as complete. A token is recorded only for an output whose Node
        has an invalidator during this run, so a token from an earlier run
        never vouches for bytes it did not see.
        Hashing uses this call's own `threads` resource: the executor still
        holds those threads for the call while it is being completed. A parent
        rehashed here, e.g. after a hasher switch, gets its stored hash refreshed.
        """
        if hashes is None:
            hashes = OutputHashes(load_hasher(None), store=True)
        threads = self.resources["threads"]
        consumed = [hashes.current(parent, threads) for parent in self.parents]
        self.metadata_dir.mkdir(parents=True, exist_ok=True)
        invalidators: dict[str, str] = {}
        for output in self.outputs:
            if not output.path.exists():
                continue
            hashes.record(output, threads)
            token = output.invalidation_token()
            if token is not None:
                invalidators[output.output_name] = token
        record = self._dependency_record(consumed, invalidators)
        self.dependencies_file.write_text(tomlkit.dumps(record))

    def recipe(self) -> dict[str, Any]:
        """Return what this call runs, as compared with the recipe in `.rip`.

        The unfilled template (or a built-in's recipe identity), the parameter
        names in declaration order, the shell path (the resolved `/bin/sh`
        when none is given), and the container policy.
        Parameter names catch a reordered signature, which would otherwise keep
        the same template while swapping what each placeholder receives.
        Absolute paths under the node store, baked in by e.g. an f-string
        with `{bam.path}`, are recorded as `<nodes>/...`, so moving `nodes/`
        does not look like a changed recipe.
        Normalized through TOML so it compares equal to what is read back.
        Computed once: template, rule and shell are fixed at construction.
        """
        if self._recipe is None:
            self._recipe = self._build_recipe()
        return copy.deepcopy(self._recipe)

    def _build_recipe(self) -> dict[str, Any]:
        record: dict[str, Any] = {
            "parameters": [name for name, _contract in self.rule._pos_inputs]
            + list(self.rule._kw_inputs)
        }
        if isinstance(self.command, str):
            record["template"] = self.command.replace(
                str(self.dag.nodes_dir) + os.sep, NODES_TOKEN + "/"
            )
        elif self.command is not None:
            record["template"] = self.command
        if self.rule.recipe_identity is not None:
            record["builtin"] = self.rule.recipe_identity
        record["shellpath"] = self.shellpath or os.path.realpath(
            SUBPROCESS_DEFAULT_SHELL
        )
        if self.rule.container_capable:
            record["container_policy"] = CONTAINER_POLICY
        return tomllib.loads(tomlkit.dumps(record))

    def read_recipe(self) -> dict[str, Any] | None:
        """Return the recipe recorded by the last successful run, or None."""
        try:
            recipe = tomllib.loads(self.dependencies_file.read_text()).get("recipe")
        except Exception:
            return None
        return recipe if isinstance(recipe, dict) else None

    def read_invalidators(self) -> dict[str, str]:
        """Return the invalidator tokens of the last successful run, by output name."""
        try:
            tokens = tomllib.loads(self.dependencies_file.read_text()).get(
                "invalidators", {}
            )
        except Exception:
            return {}
        return tokens if isinstance(tokens, dict) else {}

    def read_dependencies(self) -> list[dict] | None:
        """Return recorded parent entries, or None when missing or malformed."""
        try:
            parents = tomllib.loads(self.dependencies_file.read_text()).get("parents")
        except Exception:
            return None
        if not isinstance(parents, list) or not all(
            isinstance(parent, dict) for parent in parents
        ):
            return None
        return parents

    def _dependency_record(
        self,
        consumed: list[str | None],
        invalidators: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Return the `dependencies.toml` document for these consumed hashes."""
        config, null_paths = _encode_config(self._accumulated_config())
        data = {
            "rule": self.rule.__name__,
            "resources": self.resources,
            "config": config,
            "outputs": [
                {
                    "name": output.output_name,
                    "filename": output.path.name,
                    "type": (f"{type(output).__module__}.{type(output).__qualname__}"),
                }
                for output in self.outputs
            ],
            "parents": [
                {"node_key": parent.relative_path.as_posix(), "consumed_hash": digest}
                for parent, digest in zip(self.parents, consumed)
            ],
            "identity": {
                "format": IDENTITY_FORMAT,
                "location": self.rule.location,
                "provenance_hash": self.provenance_hash,
            },
            "recipe": self.recipe(),
        }
        if invalidators:
            data["invalidators"] = invalidators
        if null_paths:
            data["config_null_paths"] = null_paths
        if self.input_values:
            data["input_order"] = self._positional_input_order()
            data["input_values"] = [
                {
                    "name": name,
                    "type": f"{type(value).__module__}.{type(value).__qualname__}",
                    "value": repr(value),
                }
                for name, value in self.input_values.items()
            ]
        if self.shellpath is not None:
            data["execution"] = {"shellpath": self.shellpath}
        if self.container_input is not None:
            data.setdefault("execution", {})["container_input"] = self.container_input
        if self.command is not None:
            data["command"] = self._command_record()
        return data

    def _command_record(self) -> dict[str, Any]:
        """Return how this call's command was declared and realized."""
        from necroflow.construction import Executable

        if isinstance(self.rule.command, Executable):
            return {
                "kind": "python-construction",
                "source": os.path.relpath(
                    inspect.getsourcefile(self.rule.command.function),
                    self.dag.nodes_dir,
                ),
                "template": self.command,
                "realized": self.resolve(),
            }
        return {
            "kind": "shell",
            "realized": self.resolve(),
            "template": self.command,
        }

    @property
    def outputs(self) -> tuple[Node, ...]:
        return tuple(self.output_nodes.values())

    def _input_paths(self) -> dict[str, Any]:
        named_inputs = {}
        for name in self.rule.inputs.specs:
            if name in self.inputs:
                value = self.inputs[name]
                named_inputs[name] = (
                    tuple(parent.path for parent in value)
                    if isinstance(value, tuple)
                    else value.path
                )
            elif name in self.input_values:
                named_inputs[name] = self.input_values[name]
        return named_inputs

    def resolve(self) -> str | None:
        """Resolve this call command from input, output, config, and resources."""
        if self.command is None:
            return None
        return self._realize()[1]

    def _realize(self) -> tuple[str | None, str]:
        """Split the Container prefix and render the constructed shell template once."""
        if self._realized is None:
            container_input, body = split_prefix(
                self.command, self.rule.container_inputs
            )
            self.rule._validate_command(
                self.rule.__name__,
                self.rule.inputs,
                self.rule.outputs,
                body,
                self.resource_requests,
            )
            self._realized = (
                container_input,
                body.format(**self._template_substitutions()),
            )
        return self._realized

    def _template_substitutions(self) -> dict[str, Any]:
        """Return shell-quoted values for every string-template placeholder."""
        command_inputs = self._input_paths()
        substitutions: dict[str, Any] = {
            name: _ShellArguments(value) if isinstance(value, tuple) else value
            for name, value in command_inputs.items()
        }
        substitutions.update(self.config)
        command_constraints = self._constraints()
        for name, value in command_constraints.items():
            substitutions.setdefault(name, value)
        substitutions["constraint"] = _ConstraintFormatter(command_constraints)
        substitutions["tool"] = _ToolFormatter()
        for output_name, output in self.output_nodes.items():
            substitutions[output_name] = output.path
        substitutions["workdir"] = self.workdir
        return {
            key: _quote_command_substitution(value)
            for key, value in substitutions.items()
        }
