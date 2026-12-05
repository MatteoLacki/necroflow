"""Content hashers for node outputs.

A hasher turns an output path (file or directory) into a hex digest. Stored
digests are tagged with the hasher's name (`blake3:<hex>`), so a record made
by one hasher is never compared as if it came from another: it simply stops
counting as a valid consumed hash, and the consumer reruns.

Built-ins are `blake3` (default) and `sha256`. A user hasher is loaded from
`path.py:ClassName`; the class is instantiated with no arguments and must
provide a `name` attribute and a `hash_path(path, threads)` method.
"""

from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from necroflow.config import load_callable
from necroflow.fs import stat_signature

if TYPE_CHECKING:
    from necroflow.nodes import Node

DEFAULT_HASHER = "blake3"

_HASH_CHUNK_SIZE = 1024 * 1024
# Large enough that BLAKE3 splits each chunk across its threads, small enough
# that hashing never holds more than one chunk however big the output is.
_PARALLEL_CHUNK_SIZE = 64 * 1024 * 1024
_NAME_PATTERN = re.compile(r"[a-z0-9][a-z0-9_.-]*")
# An output may change again within the same filesystem timestamp tick in
# which it was hashed without changing its stat signature. Fine-grained
# filesystems (timestamps not whole seconds) tick within ~10 ms: wait that out
# and hash once more. Coarse ones (FAT: 2 s) would stall too long, so their
# signature is withheld and the hash is checked again next time.
_FINE_TICK_NS = 10_000_000
_COARSE_TICK_NS = 2_000_000_000


@runtime_checkable
class Hasher(Protocol):
    """Hash one output path using up to `threads` threads."""

    name: str

    def hash_path(self, path: Path, threads: int) -> str: ...


def _output_files(path: Path) -> list[tuple[str, Path]]:
    """Files contributing to `path`'s digest, with their names, in order.

    A file contributes only its bytes. A directory contributes every non-.rip
    file below it, sorted by path, each preceded by its relative path so that
    renames change the digest.
    """
    if path.is_file():
        return [("", path)]
    return [
        (str(file.relative_to(path)), file)
        for file in sorted(path.rglob("*"))
        if file.is_file() and ".rip" not in file.parts
    ]


class Sha256Hasher:
    """SHA-256 over the output bytes; single-threaded."""

    name = "sha256"

    def hash_path(self, path: Path, threads: int) -> str:
        digest = hashlib.sha256()
        for relative, file in _output_files(path):
            if relative:
                digest.update(relative.encode())
            with file.open("rb") as handle:
                while chunk := handle.read(_HASH_CHUNK_SIZE):
                    digest.update(chunk)
        return digest.hexdigest()


class Blake3Hasher:
    """BLAKE3 over the output bytes, spreading each chunk across `threads`."""

    name = "blake3"

    def hash_path(self, path: Path, threads: int) -> str:
        import blake3

        digest = blake3.blake3(max_threads=max(1, threads))
        buffer = bytearray()
        view = memoryview(buffer)
        for relative, file in _output_files(path):
            if relative:
                digest.update(relative.encode())
            # Grown to the largest file seen, up to one chunk: zeroing a full
            # chunk for every small output dominated hashing small files.
            needed = min(_PARALLEL_CHUNK_SIZE, max(1, file.stat().st_size))
            if len(buffer) < needed:
                view.release()
                buffer = bytearray(needed)
                view = memoryview(buffer)
            # Chunked reads, not mmap: a mapped file's pages count towards
            # this process's memory as they are read, which for a 140 GB
            # output column exhausts RAM.
            with file.open("rb", buffering=0) as handle:
                while size := handle.readinto(buffer):
                    digest.update(view[:size])
        return digest.hexdigest()


_BUILTIN_HASHERS = {"blake3": Blake3Hasher, "sha256": Sha256Hasher}


def load_hasher(spec: str | Hasher | None) -> Hasher:
    """Resolve a hasher from a built-in name, a `path.py:Class` spec, or an
    already-constructed hasher. `None` means the default."""
    if spec is None:
        spec = DEFAULT_HASHER
    if not isinstance(spec, str):
        hasher = spec
    elif spec in _BUILTIN_HASHERS:
        hasher = _BUILTIN_HASHERS[spec]()
    else:
        hasher = load_callable(spec, kind="hasher")()
    if not isinstance(hasher, Hasher):
        raise TypeError(
            f"hasher {spec!r} must provide a `name` and `hash_path(path, threads)`"
        )
    if not isinstance(hasher.name, str) or not _NAME_PATTERN.fullmatch(hasher.name):
        raise ValueError(
            f"hasher name must match {_NAME_PATTERN.pattern!r}, got {hasher.name!r}"
        )
    return hasher


class TimedHasher:
    """Delegate to `hasher`, accumulating wall seconds spent in `hash_path`.

    The total equals hashing wall time only while hashes run one at a time,
    as they do on the executor's coordinator thread and in CLI result
    materialization.
    """

    def __init__(self, hasher: Hasher) -> None:
        self.hasher = hasher
        self.name = hasher.name
        self.seconds = 0.0

    def hash_path(self, path: Path, threads: int) -> str:
        started = time.perf_counter()
        try:
            return self.hasher.hash_path(path, threads)
        finally:
            self.seconds += time.perf_counter() - started


def tagged_hash(hasher: Hasher, path: Path, threads: int) -> str:
    """`<hasher name>:<hex digest>` of `path`."""
    return f"{hasher.name}:{hasher.hash_path(path, threads)}"


def is_tagged_by(value: object, hasher: Hasher) -> bool:
    """Whether `value` is a well-formed digest produced by `hasher`."""
    if not isinstance(value, str):
        return False
    name, separator, digest = value.partition(":")
    return (
        separator == ":"
        and name == hasher.name
        and len(digest) > 0
        and all(char in "0123456789abcdef" for char in digest)
    )


class OutputHashes:
    """Current tagged content hashes of Node outputs during one invocation.

    A stored `.rip/{filename}.hash` is trusted while the output's stat
    signature still equals the one stored beside it in `.rip/{filename}.stat`
    and `hasher` made it; otherwise the output is read in full. Timestamps
    therefore only decide whether to reread an output, never whether a call
    reruns. Without `may_hash`, an untrusted stored hash gives None instead of
    a full read. With `store`, a fresh digest replaces the stored one so later
    runs trust it again, unless the output changed while it was being hashed.
    Only node-store lock holders may store.
    """

    def __init__(self, hasher: Hasher, *, may_hash: bool = True, store: bool = False):
        self.hasher = hasher
        self.may_hash = may_hash
        self.store = store
        self._digests: dict[Path, str] = {}

    def current(self, node: Node, threads: int) -> str | None:
        """Return the node's current digest, trusting its stored hash when safe."""
        known = self._digests.get(node.relative_path)
        if known is not None:
            return known
        signature, _ = stat_signature(node.path)
        stored = _trusted_stored_hash(node, signature)
        if stored is not None and is_tagged_by(stored, self.hasher):
            self._digests[node.relative_path] = stored
            return stored
        if not self.may_hash:
            return None
        digest = tagged_hash(self.hasher, node.path, threads)
        if self.store:
            self._store(node, digest, signature, threads)
        self._digests[node.relative_path] = digest
        return digest

    def record(self, node: Node, threads: int) -> str:
        """Hash a freshly produced output and store its digest."""
        node.stat_file.unlink(missing_ok=True)
        signature, _ = stat_signature(node.path)
        digest = tagged_hash(self.hasher, node.path, threads)
        self._store(node, digest, signature, threads)
        self._digests[node.relative_path] = digest
        return digest

    def _store(self, node: Node, digest: str, signature: str, threads: int) -> None:
        """Store `digest` with the stat signature it was computed under.

        Nothing is stored if the output changed while it was hashed. An
        output changed within its filesystem's timestamp tick could still
        change unseen, so it is hashed again after the tick (fine-grained
        filesystems) or stored without a signature, hence untrusted
        (coarse ones).
        """
        after, newest = stat_signature(node.path)
        if after != signature:
            return
        tick = _COARSE_TICK_NS if newest % 1_000_000_000 == 0 else _FINE_TICK_NS
        remaining = newest + tick - time.time_ns()
        if 0 < remaining and tick == _FINE_TICK_NS:
            time.sleep(remaining / 1e9)
            again = tagged_hash(self.hasher, node.path, threads)
            if again != digest or stat_signature(node.path)[0] != signature:
                return
            remaining = 0
        node.hash_file.write_text(digest)
        if remaining <= 0:
            node.stat_file.write_text(signature)
        else:
            node.stat_file.unlink(missing_ok=True)


def _trusted_stored_hash(node: Node, signature: str) -> str | None:
    """Return the stored digest if its recorded stat signature still matches."""
    try:
        if node.stat_file.read_text().strip() != signature:
            return None
        return node.hash_file.read_text().strip()
    except FileNotFoundError:
        return None
