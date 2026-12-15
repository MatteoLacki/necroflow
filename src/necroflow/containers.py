"""Container execution settings, ``{name}:`` command prefixes, and launch argv."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from necroflow.rule_call import RuleCall

# Bump when framework-owned launch semantics change (fixed argv, mounts, shell):
# that code sits outside rule hashes, so container-capable calls hash this instead.
CONTAINER_POLICY = 1

_PREFIX = re.compile(r"\s*\{([A-Za-z_][A-Za-z0-9_]*)\}:")
# Docker and Podman parse --mount values as CSV.
_MOUNT_UNSAFE = (",", '"', "\n")

_DOCKER_RUN_ARGS = (
    "--rm",
    "--init",
    "--pull=missing",
    "--user={uid}:{gid}",
    "--env=HOME=/tmp",
)


class Container(dict):
    """Read-only container settings passed to a rule as ordinary config.

    Being a mapping, the value fingerprints and serializes like any other
    config, so runtime, image, platform, and run args all enter provenance.
    The ``runtime`` key is stored only when it is not ``"docker"``, so Docker
    settings keep their identities. ``{uid}`` and ``{gid}`` in ``run_args``
    are expanded only at launch.
    """

    # Rootless Podman maps --user to a subordinate host ID unless the invoking
    # user is kept, and that ID cannot write to the call workdir.
    DEFAULT_RUN_ARGS = {
        "docker": _DOCKER_RUN_ARGS,
        "podman": (*_DOCKER_RUN_ARGS, "--userns=keep-id"),
    }

    def __init__(
        self,
        image: str,
        platform: str,
        run_args: Sequence[str] | None = None,
        runtime: str = "docker",
    ):
        if runtime not in self.DEFAULT_RUN_ARGS:
            raise ValueError(
                f"Container runtime must be one of "
                f"{', '.join(map(repr, self.DEFAULT_RUN_ARGS))}, got {runtime!r}"
            )
        if not isinstance(image, str) or "@sha256:" not in image:
            raise ValueError(f"Container image must be digest-pinned, got {image!r}")
        if not isinstance(platform, str) or not platform:
            raise ValueError(f"Container platform must be non-empty, got {platform!r}")
        if run_args is None:
            run_args = self.DEFAULT_RUN_ARGS[runtime]
        if isinstance(run_args, str) or not all(
            isinstance(arg, str) for arg in run_args
        ):
            raise TypeError("Container run_args must be a sequence of strings")
        # Plain str/tuple: TOML strings are str subclasses and TOML arrays are
        # lists, which fingerprint differently from the Python tuple spelling.
        settings = {
            "image": str(image),
            "platform": str(platform),
            "run_args": tuple(str(arg) for arg in run_args),
        }
        if runtime != "docker":
            settings["runtime"] = str(runtime)
        super().__init__(settings)

    @property
    def runtime(self) -> str:
        """The program that launches the container: ``docker`` or ``podman``."""
        return self.get("runtime", "docker")

    def __reduce__(self):
        return (
            type(self),
            (self["image"], self["platform"], self["run_args"], self.runtime),
        )

    def _read_only(self, *args, **kwargs):
        raise TypeError("Container values are read-only")

    __setitem__ = __delitem__ = clear = pop = popitem = _read_only
    setdefault = update = __ior__ = _read_only


def container_input_names(input_specs: Mapping[str, Any]) -> frozenset[str]:
    """Return inputs annotated exactly ``Container``."""
    return frozenset(name for name, ann in input_specs.items() if ann is Container)


def split_prefix(
    command: str, container_inputs: frozenset[str]
) -> tuple[str | None, str]:
    """Split a leading ``{name}:`` selecting a Container input from the command body.

    Commands whose leading placeholder is not a Container input are returned
    unchanged, so existing ``{x}:`` templates keep their meaning.
    """
    match = _PREFIX.match(command)
    if match is None or match.group(1) not in container_inputs:
        return None, command
    return match.group(1), command[match.end() :]


def _mount(src, dst, *, readonly: bool) -> str:
    for path in (src, dst):
        if any(char in str(path) for char in _MOUNT_UNSAFE):
            raise ValueError(
                f"Container bind mount path must not contain ',', '\"', or newlines: "
                f"{str(path)!r}"
            )
    spec = f"type=bind,src={src},dst={dst}"
    return spec + ",readonly" if readonly else spec


def container_argv(call: RuleCall, container: Container, body: str) -> list[str]:
    """Build ``<runtime> run`` argv: user run_args, then framework-owned arguments.

    Inputs are bound read-only at their node-store paths from their resolved
    sources; the call workdir is bound writable and used as cwd.
    """
    ids = {"{uid}": str(os.getuid()), "{gid}": str(os.getgid())}
    run_args = []
    for arg in container["run_args"]:
        for placeholder, value in ids.items():
            arg = arg.replace(placeholder, value)
        run_args.append(arg)
    mounts = {
        parent.path: _mount(parent.path.resolve(), parent.path, readonly=True)
        for parent in call.parents
    }
    workdir = call.workdir
    return [
        container.runtime,
        "run",
        *run_args,
        f"--platform={container['platform']}",
        *(arg for spec in mounts.values() for arg in ("--mount", spec)),
        "--mount",
        _mount(workdir.resolve(), workdir, readonly=False),
        f"--workdir={workdir}",
        "--entrypoint=/bin/sh",
        container["image"],
        "-c",
        body,
    ]
