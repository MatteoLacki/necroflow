"""Job TOML loading and grid expansion."""

from __future__ import annotations

import importlib.util
import sys
from functools import cache
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

import tomlkit

from necroflow.grid import iter_configs, path_parts


def _module_name(path: Path) -> str:
    """Return the normal import name implied by a source path."""

    parts = [path.stem]
    parent = path.parent
    while (parent / "__init__.py").is_file():
        parts.insert(0, parent.name)
        parent = parent.parent
    return ".".join(parts)


def load_module(path: str | Path, *, kind: str = "module"):
    """Load a Python file as a fresh module with its directory on ``sys.path``."""

    path = Path(path).resolve()
    if not path.exists():
        raise FileNotFoundError(f"{kind} file not found: {path}")
    mod_spec = importlib.util.spec_from_file_location(_module_name(path), path)
    if mod_spec is None or mod_spec.loader is None:
        raise ImportError(f"could not import {kind} file: {path}")
    module = importlib.util.module_from_spec(mod_spec)
    sys.path.insert(0, str(path.parent))
    try:
        mod_spec.loader.exec_module(module)
    finally:
        sys.path.pop(0)
    return module


@dataclass(frozen=True)
class JobConfig:
    """One concrete job config after TOML grid expansion."""

    label: str
    config: dict[str, Any]
    pipeline_spec: str | None
    request_labels: list[str] | None


@cache
def load_callable(spec: str, *, kind: str = "callable") -> Callable:
    """Load a user callable from a 'path.py:function_name' spec."""
    if ":" not in spec:
        raise ValueError(f"{kind} spec must be 'file.py:function_name', got {spec!r}")
    path_str, func_name = spec.rsplit(":", 1)
    path = Path(path_str).resolve()
    module = load_module(path, kind=f"{kind}-{func_name}")
    if not hasattr(module, func_name):
        raise AttributeError(f"{kind} function {func_name!r} not found in {path}")
    value = getattr(module, func_name)
    if not callable(value):
        raise TypeError(f"{kind} target {func_name!r} in {path} is not callable")
    return value


def _merge_tables(base: dict[str, Any], child: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge two config tables, preferring child values."""
    merged = dict(base)
    for name, value in child.items():
        inherited = merged.get(name)
        if isinstance(inherited, dict) and isinstance(value, dict):
            value = _merge_tables(inherited, value)
        merged[name] = value
    return merged


def _get_table(config: dict[str, Any], path: str) -> dict[str, Any]:
    """Return a config table by its absolute dotted path."""
    value: Any = config
    for name in path.split("."):
        value = value[name]
    return value


def _resolve_extends(config: dict[str, Any]) -> dict[str, Any]:
    """Resolve inheritance for top-level config tables."""
    cache: dict[str, dict[str, Any]] = {}
    resolving: list[str] = []

    def resolve(path: str) -> dict[str, Any]:
        if path in cache:
            return cache[path]
        if path in resolving:
            cycle = resolving[resolving.index(path) :] + [path]
            raise ValueError(f"config table inheritance cycle: {' -> '.join(cycle)}")
        resolving.append(path)
        value = _get_table(config, path)
        if ".extends" not in value:
            cache[path] = value
            resolving.pop()
            return value
        base_path = value[".extends"]
        if not isinstance(base_path, str) or not all(base_path.split(".")):
            raise ValueError(
                f"config table {path!r} .extends must be a dotted path string"
            )
        try:
            base_value = _get_table(config, base_path)
        except (KeyError, TypeError) as exc:
            raise ValueError(
                f"config table {path!r} extends missing table {base_path!r}"
            ) from exc
        if not isinstance(base_value, dict):
            raise ValueError(f"config table {path!r} extends non-table {base_path!r}")
        base = resolve(base_path)
        child = {name: item for name, item in value.items() if name != ".extends"}
        cache[path] = _merge_tables(base, child)
        resolving.pop()
        return cache[path]

    resolved = dict(config)
    for name, value in config.items():
        if not isinstance(value, dict) or ".extends" not in value:
            continue
        resolved[name] = resolve(name)
    return resolved


_GRID_SUFFIX = "__grid"


def _apply_patch(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    """Deep-merge a patch over a job config before its grids are expanded.

    Tables merge key by key; anything else is replaced. A patch key also
    replaces the base key's other form, so ``x`` replaces ``x__grid`` and
    ``x__grid`` replaces ``x``.
    """
    merged = dict(base)
    for name, value in patch.items():
        stem = name.removesuffix(_GRID_SUFFIX)
        for other in (stem, stem + _GRID_SUFFIX):
            if other != name:
                merged.pop(other, None)
        inherited = merged.get(name)
        if isinstance(inherited, dict) and isinstance(value, dict):
            value = _apply_patch(inherited, value)
        merged[name] = value
    return merged


def _contains_table(value: Any) -> bool:
    if isinstance(value, dict):
        return True
    return isinstance(value, list) and any(_contains_table(item) for item in value)


def _config_setting(setting: str) -> dict[str, Any]:
    """Turn one ``KEY=VALUE`` setting into a patch.

    Dotted keys address nested tables. VALUE is read as a TOML value, so
    ``8`` is an integer and ``false`` a boolean; text that is not TOML is
    kept as a string, so paths need no quotes. Tables, inline or inside an
    array, are rejected: they belong in a ``--patch`` file.
    """
    key, separator, text = setting.partition("=")
    parts = path_parts(key)
    if not separator or not all(parts):
        raise ValueError(f"--config expects KEY=VALUE, got {setting!r}")
    try:
        value: Any = tomlkit.parse(f"value = {text}").unwrap()["value"]
    except tomlkit.exceptions.TOMLKitError:
        value = text
    if _contains_table(value):
        raise ValueError(
            f"--config sets values, not tables; put {setting!r} in a --patch file"
        )
    for part in reversed(parts):
        value = {part: value}
    return value


def _load_toml(path: Path, *, kind: str) -> tomlkit.TOMLDocument:
    if not path.exists():
        raise FileNotFoundError(f"{kind} file not found: {path}")
    return tomlkit.parse(path.read_text(encoding="utf-8"))


def iter_job_configs(
    path: str | Path,
    *,
    require_pipeline: bool = False,
    short_names: bool = False,
    patches: Sequence[str | Path] = (),
    config_settings: Sequence[str] = (),
) -> Iterator[JobConfig]:
    """Yield metadata-stripped job configs after TOML grid expansion.

    ``patches`` are TOML files, then ``config_settings`` are ``KEY=VALUE``
    strings, merged over the job in order before its grids are expanded; see
    ``_apply_patch`` and ``_config_setting``.
    """
    job_path = Path(path)
    doc = _load_toml(job_path, kind="job")
    if patches or config_settings:
        merged = doc.unwrap()
        for patch_path in patches:
            patch = _load_toml(Path(patch_path), kind="patch").unwrap()
            merged = _apply_patch(merged, patch)
        for setting in config_settings:
            merged = _apply_patch(merged, _config_setting(setting))
        # Round-trip so arrays of tables become tomlkit AoTs for table grids.
        doc = tomlkit.parse(tomlkit.dumps(merged))
    for label, config_dict in iter_configs(
        doc, base_stem=job_path.stem, short_names=short_names
    ):
        config_dict = _resolve_extends(config_dict)
        pipeline_spec = config_dict.get(".pipeline")
        if require_pipeline and not pipeline_spec:
            raise ValueError(f"job TOML {job_path} has no '.pipeline' key")
        request_labels = _request_labels(config_dict.get(".requests"), job_path)
        factory_config = {
            k: v for k, v in config_dict.items() if not str(k).startswith(".")
        }
        yield JobConfig(
            label=label,
            config=factory_config,
            pipeline_spec=pipeline_spec,
            request_labels=request_labels,
        )


def _request_labels(value: Any, job_path: Path) -> list[str] | None:
    """Validate an optional ``.requests`` list of Pipeline labels."""
    if value is None:
        return None
    if not isinstance(value, list) or not all(
        isinstance(label, str) for label in value
    ):
        raise ValueError(f"job TOML {job_path} '.requests' must be a list of strings")
    return list(value)
