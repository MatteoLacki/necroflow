from __future__ import annotations

from collections.abc import Mapping, Sequence, Set
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

# Stamped into .rip/dependencies.toml by RuleCall.write_dependencies and carried in
# the hash domain so a format bump cannot leave the stored marker and the hash
# disagreeing.
IDENTITY_FORMAT = "v5"
PROVENANCE_HASH_DOMAIN = f"necroflow.provenance-hash/{IDENTITY_FORMAT}"


class FingerprintValueError(TypeError):
    """Raised when the default fingerprint cannot encode a Python value."""


def _frame(tag: bytes, payloads: Sequence[bytes]) -> bytes:
    """Encode a tagged sequence with unambiguous length boundaries."""
    result = bytearray(tag)
    result.extend(len(payloads).to_bytes(8, "big"))
    for payload in payloads:
        result.extend(len(payload).to_bytes(8, "big"))
        result.extend(payload)
    return bytes(result)


def canonical_bytes(value: Any, *, path: str = "value") -> bytes:
    """Encode supported values deterministically with types and boundaries."""

    if value is None:
        return _frame(b"none", ())
    if isinstance(value, bool):
        return _frame(b"bool", (b"1" if value else b"0",))
    if isinstance(value, int):
        return _frame(b"int", (str(value).encode(),))
    if isinstance(value, float):
        if value != value:
            encoded = b"nan"
        elif value == float("inf"):
            encoded = b"inf"
        elif value == float("-inf"):
            encoded = b"-inf"
        else:
            encoded = value.hex().encode()
        return _frame(b"float", (encoded,))
    if isinstance(value, str):
        return _frame(b"str", (value.encode("utf-8"),))
    if isinstance(value, bytes):
        return _frame(b"bytes", (value,))
    if isinstance(value, Path):
        return _frame(b"path", (str(value).encode("utf-8"),))
    if isinstance(value, datetime):
        return _frame(b"datetime", (value.isoformat().encode(),))
    if isinstance(value, date):
        return _frame(b"date", (value.isoformat().encode(),))
    if isinstance(value, time):
        return _frame(b"time", (value.isoformat().encode(),))
    if isinstance(value, Mapping):
        entries = []
        keys = list(value)
        for key in keys:
            if not isinstance(key, str):
                raise FingerprintValueError(
                    f"{path}: fingerprint mappings require string keys, got {type(key).__name__}"
                )
        for key in sorted(keys):
            entries.append(
                _frame(
                    b"entry",
                    (
                        canonical_bytes(key, path=f"{path}.<key>"),
                        canonical_bytes(value[key], path=f"{path}.{key}"),
                    ),
                )
            )
        return _frame(b"mapping", entries)
    if isinstance(value, tuple):
        return _frame(
            b"tuple",
            [
                canonical_bytes(item, path=f"{path}[{i}]")
                for i, item in enumerate(value)
            ],
        )
    if isinstance(value, list):
        return _frame(
            b"list",
            [
                canonical_bytes(item, path=f"{path}[{i}]")
                for i, item in enumerate(value)
            ],
        )
    if isinstance(value, (set, frozenset)):
        items = sorted(canonical_bytes(item, path=f"{path}[]") for item in value)
        return _frame(b"frozenset" if isinstance(value, frozenset) else b"set", items)
    raise FingerprintValueError(
        f"{path}: unsupported fingerprint value {type(value).__name__}; "
        "use a supported deterministic configuration value"
    )
