"""Job TOML loading and grid expansion."""

from __future__ import annotations

import csv
import importlib.util
import sys
from functools import cache
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

import tomlkit

from necroflow.grid import iter_configs, path_parts, sanitize_for_filename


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

    def job_toml(self) -> str:
        """Render this config as a job TOML that runs it again as one job.

        Saved under the job's own name, the file yields a job of the same name.
        """
        doc: dict[str, Any] = {}
        if self.pipeline_spec is not None:
            doc[".pipeline"] = self.pipeline_spec
        if self.request_labels is not None:
            doc[".requests"] = self.request_labels
        doc.update(self.config)
        return tomlkit.dumps(doc)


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
    if not separator or not all(path_parts(key)):
        raise ValueError(f"--config expects KEY=VALUE, got {setting!r}")
    return _value_patch(key, text, source=f"--config {setting!r}")


def _value_patch(key: str, text: str, *, source: str) -> dict[str, Any]:
    """Read ``text`` as a TOML value, else a string, and nest it under ``key``."""
    try:
        value: Any = tomlkit.parse(f"value = {text}").unwrap()["value"]
    except tomlkit.exceptions.TOMLKitError:
        value = text
    if _contains_table(value):
        raise ValueError(f"{source} sets a table; tables belong in a --patch file")
    for part in reversed(path_parts(key)):
        value = {part: value}
    return value


CONFIG_TABLE_ID_COLUMN = "id"
_CONFIG_TABLE_DELIMITERS = {".csv": ",", ".tsv": "\t"}


def _names_job_key(job: dict[str, Any], column: str) -> bool:
    """Whether a config-table column may set this key of the job.

    Metadata keys (``.requests``, ``.pipeline``) may always be set; any other
    column must name a key the job already has, plain or gridded.
    """
    parts = path_parts(column)
    if not all(parts):
        return False
    if parts[0].startswith("."):
        return True
    table: Any = job
    for part in parts[:-1]:
        table = table.get(part)
        if not isinstance(table, dict):
            return False
    stem = parts[-1].removesuffix(_GRID_SUFFIX)
    return stem in table or stem + _GRID_SUFFIX in table


def _config_table_rows(
    path: Path, job: dict[str, Any]
) -> list[tuple[str, dict[str, Any]]]:
    """Read a CSV/TSV config table into one labelled patch per row.

    Columns are dotted job keys and must already exist in ``job``; cells are
    read like ``--config`` values and must not be empty. An ``id`` column names
    each row's results; without one rows are named ``row+1``, ``row+2``, ...
    """
    delimiter = _CONFIG_TABLE_DELIMITERS.get(path.suffix.lower())
    if delimiter is None:
        raise ValueError(f"config table {path} must be a .csv or .tsv file")
    if not path.exists():
        raise FileNotFoundError(f"config table file not found: {path}")
    with path.open(newline="", encoding="utf-8") as handle:
        lines = [line for line in csv.reader(handle, delimiter=delimiter) if line]
    if len(lines) < 2:
        raise ValueError(f"config table {path} needs a header and at least one row")
    header, *rows = lines
    duplicates = sorted({column for column in header if header.count(column) > 1})
    if duplicates:
        raise ValueError(f"config table {path} repeats columns {duplicates}")
    unknown = [
        column
        for column in header
        if column != CONFIG_TABLE_ID_COLUMN and not _names_job_key(job, column)
    ]
    if unknown:
        raise ValueError(
            f"config table {path} has columns that are not keys of the job: {unknown}"
        )
    labelled_patches = []
    for number, cells in enumerate(rows, start=1):
        if len(cells) != len(header):
            raise ValueError(
                f"config table {path} row {number} has {len(cells)} cells, "
                f"expected {len(header)}"
            )
        empty = [column for column, cell in zip(header, cells) if not cell]
        if empty:
            raise ValueError(
                f"config table {path} row {number} has empty cells in {empty}"
            )
        label = f"row+{number}"
        patch: dict[str, Any] = {}
        for column, cell in zip(header, cells):
            if column == CONFIG_TABLE_ID_COLUMN:
                label = sanitize_for_filename(cell)
                continue
            source = f"config table {path} row {number} column {column!r}"
            patch = _apply_patch(patch, _value_patch(column, cell, source=source))
        labelled_patches.append((label, patch))
    return labelled_patches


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
    config_table: str | Path | None = None,
) -> Iterator[JobConfig]:
    """Yield metadata-stripped job configs after TOML grid expansion.

    Over the job are merged, in order and before its grids are expanded:
    ``patches`` (TOML files), one row of ``config_table`` (a CSV/TSV file;
    each row makes its own jobs) and ``config_settings`` (``KEY=VALUE``
    strings). See ``_apply_patch``, ``_config_table_rows`` and
    ``_config_setting``.
    """
    job_path = Path(path)
    doc = _load_toml(job_path, kind="job")
    variants = [(job_path.stem, doc)]
    if patches or config_settings or config_table is not None:
        merged = doc.unwrap()
        for patch_path in patches:
            patch = _load_toml(Path(patch_path), kind="patch").unwrap()
            merged = _apply_patch(merged, patch)
        rows = (
            [(job_path.stem, {})]
            if config_table is None
            else [
                (f"{job_path.stem}__{label}", row)
                for label, row in _config_table_rows(Path(config_table), merged)
            ]
        )
        variants = []
        for stem, row in rows:
            variant = _apply_patch(merged, row)
            for setting in config_settings:
                variant = _apply_patch(variant, _config_setting(setting))
            # Round-trip so arrays of tables become tomlkit AoTs for table grids.
            variants.append((stem, tomlkit.parse(tomlkit.dumps(variant))))
    for stem, variant_doc in variants:
        yield from _expanded_job_configs(
            variant_doc, stem, job_path, require_pipeline, short_names
        )


def _expanded_job_configs(
    doc, stem: str, job_path: Path, require_pipeline: bool, short_names: bool
) -> Iterator[JobConfig]:
    """Expand one merged job document's grids into JobConfigs."""
    for label, config_dict in iter_configs(
        doc, base_stem=stem, short_names=short_names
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
