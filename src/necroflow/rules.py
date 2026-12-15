from __future__ import annotations

from collections import namedtuple
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import inspect
import os
from pathlib import Path
import re
import sys
from types import UnionType
from string import Formatter
from typing import (
    Annotated,
    Any,
    Generic,
    TypeVar,
    Union,
    cast,
    get_args,
    get_origin,
    overload,
    ParamSpec,
    TYPE_CHECKING,
)

from necroflow.config import _module_name
from necroflow.containers import container_input_names, split_prefix
from necroflow.contexts import NamedValues
from necroflow.nodes import Node, _is_nodetype
from necroflow.workflow import _active_pipeline
from necroflow.declarations import parse_declaration
from necroflow.resources import resource_value
from necroflow.construction import (
    Executable,
    Construction,
    _current_build,
    current_build,
)

BUILTIN_COMMAND_PLACEHOLDERS = {"workdir", "constraint", "tool"}

if TYPE_CHECKING:
    from necroflow.pipeline import Pipeline
    from necroflow.rule_call import RuleCall

_Params = ParamSpec("_Params")
_ReturnT = TypeVar("_ReturnT")
_OutputT = TypeVar("_OutputT", bound=Node)

_SI_SUFFIXES = {"K": 10**3, "M": 10**6, "G": 10**9, "T": 10**12, "P": 10**15}
_BIN_SUFFIXES = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40, "Pi": 2**50}


def _module_location(module: str) -> str:
    """Return a module's import name; `__main__` becomes the name its file implies.

    A workflow run as a script and the same file loaded by the CLI then give
    their rules one location, and so one provenance folder per call.
    """
    if module != "__main__":
        return module
    path = getattr(sys.modules.get("__main__"), "__file__", None)
    return _module_name(Path(path).resolve()) if path else module


def _qualified_name(obj: Any) -> str:
    """Return `module.qualname` of a function or class."""
    return f"{_module_location(obj.__module__)}.{obj.__qualname__}"


def default_thread_cap() -> int:
    """Threads a run may use when no cap is given: the machine's CPU count."""
    return os.cpu_count() or 1


def parse_resource(s: str | int | float) -> int | float:
    """Parse a resource value with optional unit suffix.

    SI (1000-based):     K  M  G  T  P
    Binary (1024-based): Ki Mi Gi Ti Pi
    Plain numeric strings are parsed; int and float quantities pass through.
    """
    if isinstance(s, (int, float)):
        return s
    s = s.strip()
    for suffix, mult in _BIN_SUFFIXES.items():  # binary first — longer suffixes
        if s.endswith(suffix):
            return int(s[: -len(suffix)]) * mult
    for suffix, mult in _SI_SUFFIXES.items():
        if s.endswith(suffix):
            return int(s[: -len(suffix)]) * mult
    try:
        return int(s)
    except ValueError:
        return float(s)


class Inputs:
    """Declare positional Node/mixed inputs and keyword config inputs."""

    def __init__(self, **specs):
        """Store named declarations in their insertion order."""
        self.specs = specs


class Outputs:
    """Declare rule outputs by name: Outputs(bam=Bam, log=Log)."""

    def __init__(self, **specs):
        """Store named declarations in their insertion order."""
        self.specs = specs


class Constraints:
    """Declare scheduler constraints: Constraints(threads=4, ram="250Mi")."""

    def __init__(self, **kwargs):
        """Store named scheduler constraints in declaration order."""
        self.specs = kwargs


@dataclass(frozen=True)
class Many:
    """Set inclusive size bounds for a variadic Node input."""

    min: int = 1
    max: int | None = None

    def __post_init__(self) -> None:
        """Reject non-integral, negative, or contradictory bounds."""
        if isinstance(self.min, bool) or not isinstance(self.min, int) or self.min < 0:
            raise ValueError(
                f"Many.min must be a non-negative integer, got {self.min!r}"
            )
        if self.max is not None and (
            isinstance(self.max, bool) or not isinstance(self.max, int)
        ):
            raise ValueError(f"Many.max must be an integer or None, got {self.max!r}")
        if self.max is not None and self.max < self.min:
            raise ValueError(
                f"Many.max must be greater than or equal to min, got "
                f"min={self.min!r}, max={self.max!r}"
            )


@dataclass(frozen=True)
class _NodeInputContract:
    element_type: Any
    variadic: bool = False
    collection: type = tuple
    many: Many | None = None
    value_types: tuple[Any, ...] = ()

    @property
    def hybrid(self) -> bool:
        """Return whether this fixed input also accepts non-Node values."""
        return bool(self.value_types)


def _pascal_to_snake(name: str) -> str:
    """Convert a Node class name into its default output name."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def _union_members(ann) -> tuple:
    """Return members of either supported union spelling, or an empty tuple."""
    return get_args(ann) if get_origin(ann) in (UnionType, Union) else ()


def _is_nodetype_union(ann) -> bool:
    """Return whether an annotation is a non-empty all-Node union."""
    members = _union_members(ann)
    return bool(members) and all(_is_nodetype(member) for member in members)


def _node_input_contract(
    rule_name: str, input_name: str, annotation: Any
) -> _NodeInputContract | None:
    """Classify an input annotation as a positional Node contract or config.

    Fixed Node subclasses and unions containing Node subclasses produce positional contracts.
    A fixed mixed union may select either a managed Node or a plain value.
    ``tuple[Node, ...]`` or ``list[Node]`` produces a variadic contract, optionally bounded
    by one ``Many`` item in ``Annotated`` metadata. Invalid or ambiguous Node
    declarations raise immediately; ordinary config annotations return
    ``None`` and are therefore handled as keyword inputs by ``Command``.
    """
    base = annotation
    metadata: tuple[Any, ...] = ()
    if get_origin(annotation) is Annotated:
        base, *metadata_values = get_args(annotation)
        metadata = tuple(metadata_values)

    many_values = [value for value in metadata if isinstance(value, Many)]
    if len(many_values) > 1:
        raise TypeError(
            f"Command {rule_name!r}: input {input_name!r} has more than one Many marker"
        )
    many = many_values[0] if many_values else None

    if get_origin(base) in (tuple, list):
        return _collection_input_contract(rule_name, input_name, base, many)
    if many is not None:
        raise TypeError(
            f"Command {rule_name!r}: input {input_name!r} uses Many on a non-variadic "
            "Node tuple"
        )
    if _is_nodetype(base):
        return _NodeInputContract(base)
    members = _union_members(base)
    if any(_is_nodetype(member) for member in members):
        value_types = tuple(member for member in members if not _is_nodetype(member))
        return _NodeInputContract(base, value_types=value_types)
    return None


def _collection_input_contract(
    rule_name: str, input_name: str, base: Any, many: Many | None
) -> _NodeInputContract | None:
    """Classify a ``tuple``/``list`` annotation as a variadic Node group or config."""
    collection = get_origin(base)
    tuple_args = get_args(base)
    is_homogeneous = (
        collection is tuple and len(tuple_args) == 2 and tuple_args[1] is Ellipsis
    ) or (collection is list and len(tuple_args) == 1)
    if not is_homogeneous:
        if many is not None or any(
            _is_nodetype(item) or _is_nodetype_union(item) for item in tuple_args
        ):
            raise TypeError(
                f"Command {rule_name!r}: input {input_name!r} uses a fixed-length "
                "Node tuple; use tuple[Node, ...]"
            )
        return None

    element_type = tuple_args[0]
    element_members = _union_members(element_type)
    if any(_is_nodetype(m) for m in element_members) and not all(
        _is_nodetype(m) for m in element_members
    ):
        raise TypeError(
            f"Command {rule_name!r}: input {input_name!r} mixes "
            f"Node and non-Node {collection.__name__} element union members"
        )
    if _is_nodetype(element_type) or _is_nodetype_union(element_type):
        return _NodeInputContract(
            element_type, variadic=True, collection=collection, many=many
        )
    if many is not None:
        raise TypeError(
            f"Command {rule_name!r}: input {input_name!r} uses Many with "
            f"a {collection.__name__} whose element type is not a Node"
        )
    return None


def _type_contract_name(ann) -> str:
    """Render a Node contract for validation error messages."""
    members = _union_members(ann)
    if members:
        return " | ".join(sorted(_type_contract_name(member) for member in members))
    return ann.__name__ if hasattr(ann, "__name__") else repr(ann)


def _matches_node_type(actual, expected) -> bool:
    """Return whether an actual Node satisfies a type or union contract."""
    members = _union_members(expected)
    if members:
        return any(
            _is_nodetype(member) and _matches_node_type(actual, member)
            for member in members
        )
    return _is_nodetype(expected) and issubclass(actual, expected)


def _matches_value_type(value: Any, expected: Any) -> bool:
    """Check one plain value against the non-Node arms of an annotation."""
    members = _union_members(expected) or (expected,)
    for member in members:
        if _is_nodetype(member):
            continue
        try:
            if isinstance(value, member):
                return True
        except TypeError:
            # Match existing config behavior for typing-only annotations such as
            # Literal and parameterized containers that isinstance cannot inspect.
            return True
    return False


_OutputT2 = TypeVar("_OutputT2", bound=Node)
_OutputT3 = TypeVar("_OutputT3", bound=Node)
_OutputT4 = TypeVar("_OutputT4", bound=Node)
_OutputT5 = TypeVar("_OutputT5", bound=Node)
_OutputT6 = TypeVar("_OutputT6", bound=Node)


@overload
def outputs(type1: type[_OutputT], /) -> _OutputT: ...


@overload
def outputs(
    type1: type[_OutputT], type2: type[_OutputT2], /
) -> tuple[_OutputT, _OutputT2]: ...


@overload
def outputs(
    type1: type[_OutputT], type2: type[_OutputT2], type3: type[_OutputT3], /
) -> tuple[_OutputT, _OutputT2, _OutputT3]: ...


@overload
def outputs(
    type1: type[_OutputT],
    type2: type[_OutputT2],
    type3: type[_OutputT3],
    type4: type[_OutputT4],
    /,
) -> tuple[_OutputT, _OutputT2, _OutputT3, _OutputT4]: ...


@overload
def outputs(
    type1: type[_OutputT],
    type2: type[_OutputT2],
    type3: type[_OutputT3],
    type4: type[_OutputT4],
    type5: type[_OutputT5],
    /,
) -> tuple[_OutputT, _OutputT2, _OutputT3, _OutputT4, _OutputT5]: ...


@overload
def outputs(
    type1: type[_OutputT],
    type2: type[_OutputT2],
    type3: type[_OutputT3],
    type4: type[_OutputT4],
    type5: type[_OutputT5],
    type6: type[_OutputT6],
    /,
) -> tuple[_OutputT, _OutputT2, _OutputT3, _OutputT4, _OutputT5, _OutputT6]: ...


@overload
def outputs(*node_types: type[Node]) -> tuple[Node, ...]: ...


def outputs(*node_types: type[Node]) -> Node | tuple[Node, ...]:
    """Declare one artifact or unpack several artifacts in a command body.

    The decorator analyses names/types once. During construction this retrieves
    the corresponding typed artifacts. One type returns one artifact; multiple
    types return a tuple in the same order.
    """
    return current_build().outputs(node_types)


class Command(Generic[_Params, _ReturnT]):
    """A declared rule: validates inputs and produces output Nodes when called."""

    def __init__(self):
        raise TypeError("Use @command with outputs(...) and shell(...) in the body")

    @classmethod
    def _create(cls, *args, **kwargs):
        """Construct framework declarations without exposing a second public DSL."""
        declaration = object.__new__(cls)
        declaration._initialize(*args, **kwargs)
        return declaration

    def _initialize(
        self,
        name: str,
        inputs: Inputs,
        outputs: Outputs,
        command: Executable | str | None,
        constraints: Constraints | None = None,
        info: str | None = None,
        repeat: int = 1,
        recipe_identity: str | None = None,
        materializer: Callable | None = None,
        input_defaults: Mapping[str, Any] | None = None,
        resource_defaults: Mapping[str, Any] | None = None,
        resource_types: Mapping[str, type] | None = None,
        signature: inspect.Signature | None = None,
        location: str = "",
    ):
        """Validate and store a rule declaration and derive its call schema.

        `location` is where the rule is defined (`module.qualname` of a decorated
        function); with the name it identifies the rule in provenance hashes.
        """
        self.__name__ = name
        self.location = location
        self.inputs = inputs
        self._validate_outputs(name, outputs)
        self.outputs = outputs
        self.command = command
        self.recipe_identity = recipe_identity
        self.materializer = materializer
        self.resource_defaults = dict(resource_defaults or {})
        self.resource_types = dict(resource_types or {})
        self.constraints = self._merged_constraints(constraints, self.resource_defaults)
        self.repeat = self._validate_repeat(repeat)
        self.info = info
        self._init_call_schema(name, inputs, input_defaults, signature)
        self._validate_names(name, inputs, outputs)
        output_names = list(outputs.specs)
        self._multi = len(output_names) > 1
        self._return_type = (
            namedtuple(f"{name}_outputs", output_names) if self._multi else None
        )
        self.container_inputs = container_input_names(inputs.specs)
        self.container_capable = self._validate_command_form(
            name, inputs, outputs, command
        )

    @staticmethod
    def _merged_constraints(
        constraints: Constraints | None, resource_defaults: Mapping[str, Any]
    ) -> dict:
        """Combine declared constraints with resource defaults, rejecting duplicates."""
        merged = dict(constraints.specs) if constraints else {}
        overlap = merged.keys() & resource_defaults.keys()
        if overlap:
            raise ValueError(f"resources declared twice: {sorted(overlap)}")
        merged.update(resource_defaults)
        return merged

    def _init_call_schema(
        self,
        name: str,
        inputs: Inputs,
        input_defaults: Mapping[str, Any] | None,
        signature: inspect.Signature | None,
    ) -> None:
        """Split inputs into positional Node and keyword config inputs with defaults."""
        contracts = {
            input_name: _node_input_contract(name, input_name, annotation)
            for input_name, annotation in inputs.specs.items()
        }
        self._pos_inputs = [
            (input_name, contract)
            for input_name, contract in contracts.items()
            if contract is not None
        ]
        self._kw_inputs = {
            input_name: inputs.specs[input_name]
            for input_name, contract in contracts.items()
            if contract is None
        }
        self._declaration_signature = signature
        self._input_defaults, self._pos_input_defaults = self._validated_input_defaults(
            input_defaults, contracts
        )
        self._validate_config_values(self._input_defaults)
        self._signature = (
            signature if signature is not None else self._build_signature()
        )

    def _validate_names(self, name: str, inputs: Inputs, outputs: Outputs) -> None:
        """Reject names that collide with built-in placeholders or constraints."""
        declared = set(inputs.specs) | set(outputs.specs)
        reserved = BUILTIN_COMMAND_PLACEHOLDERS & (
            declared | set(self.resource_defaults)
        )
        if reserved:
            raise ValueError(
                f"Command {name!r}: reserved command placeholder name used as input/output: "
                f"{sorted(reserved)}"
            )
        shadowed = (set(self.constraints) | {"threads"}) & declared
        if shadowed:
            raise ValueError(
                f"Command {name!r}: input/output name collides with a resource "
                f"constraint name: {sorted(shadowed)}. Rename the input/output, "
                "or the constraint if it is declared on this rule."
            )

    def _validate_command_form(
        self, name: str, inputs: Inputs, outputs: Outputs, command: Any
    ) -> bool:
        """Validate the command form and return whether it can run in a container."""
        if isinstance(command, Executable):
            return bool(self.container_inputs)
        if command is None:
            return False
        if not isinstance(command, str):
            raise TypeError(
                "internal command must be an Executable, shell string, or None"
            )
        self._validate_command(name, inputs, outputs, command, self.constraints)
        container_input, body = split_prefix(command, self.container_inputs)
        if container_input is not None and not body.strip():
            raise ValueError(f"Command {name!r}: container command body is empty")
        return container_input is not None

    @staticmethod
    def _validate_outputs(name: str, outputs: Outputs) -> None:
        """Require concrete Node subclasses with explicit filenames for every output."""
        for output_name, output_type in outputs.specs.items():
            if not _is_nodetype(output_type):
                raise TypeError(
                    f"Command {name!r}: output {output_name!r} must be a Node, "
                    f"got {output_type!r}"
                )
            if output_type.filename is None:
                raise TypeError(
                    f"Command {name!r}: output {output_name!r} Node "
                    f"{output_type.__name__} must define filename"
                )

    def _validated_input_defaults(
        self,
        input_defaults: Mapping[str, Any] | None,
        contracts: dict[str, _NodeInputContract | None],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Split validated config and hybrid positional defaults."""
        if input_defaults is None:
            return {}, {}
        if not isinstance(input_defaults, Mapping):
            raise TypeError(
                f"Command {self.__name__!r}: input_defaults must be a mapping"
            )
        defaults = dict(input_defaults)
        unknown = [name for name in defaults if name not in contracts]
        if unknown:
            raise TypeError(
                f"Command {self.__name__!r}: unknown input defaults: "
                f"{sorted(unknown, key=repr)!r}"
            )
        config_defaults = {}
        positional_defaults = {}
        for name, value in defaults.items():
            contract = contracts[name]
            if contract is None:
                config_defaults[name] = value
            else:
                self._validate_positional_default(name, contract, value)
                positional_defaults[name] = value

        seen_default = False
        for name, _contract in self._pos_inputs:
            if name in positional_defaults:
                seen_default = True
            elif seen_default and self._declaration_signature is None:
                raise TypeError(
                    f"Command {self.__name__!r}: positional input {name!r} without a "
                    "default follows a positional input with a default"
                )
        return config_defaults, positional_defaults

    def _validate_positional_default(
        self, name: str, contract: _NodeInputContract, value: Any
    ) -> None:
        """Allow defaults only on hybrid inputs, and only as matching plain values."""
        if not contract.hybrid:
            raise TypeError(
                f"Command {self.__name__!r}: Node input {name!r} must not have a default"
            )
        if isinstance(value, Node):
            raise TypeError(
                f"Command {self.__name__!r}: hybrid input {name!r} has a "
                "Node-valued default; managed Nodes must be supplied per Pipeline"
            )
        if not _matches_value_type(value, contract.element_type):
            expected = " | ".join(
                sorted(_type_contract_name(item) for item in contract.value_types)
            )
            raise TypeError(
                f"Command {self.__name__!r}: default for hybrid input {name!r} "
                f"expected {expected}, got {type(value).__name__!r}"
            )

    def _build_signature(self) -> inspect.Signature:
        """Build the args/kwargs signature that ``__call__`` binds against.

        Node/mixed positional inputs become ``POSITIONAL_OR_KEYWORD`` so a
        caller may name them; plain config inputs stay ``KEYWORD_ONLY``,
        matching their existing call-site behavior.
        """
        params = [
            inspect.Parameter(
                name,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=self._pos_input_defaults.get(name, inspect.Parameter.empty),
            )
            for name, _contract in self._pos_inputs
        ]
        params += [
            inspect.Parameter(
                name,
                inspect.Parameter.KEYWORD_ONLY,
                default=self._input_defaults.get(name, inspect.Parameter.empty),
            )
            for name in self._kw_inputs
        ]
        params += [
            inspect.Parameter(name, inspect.Parameter.KEYWORD_ONLY, default=value)
            for name, value in self.resource_defaults.items()
        ]
        return inspect.Signature(params)

    @staticmethod
    def _validate_repeat(repeat: int) -> int:
        """Return a valid positive attempt count or raise immediately."""
        if isinstance(repeat, bool) or not isinstance(repeat, int) or repeat < 1:
            raise ValueError(f"repeat must be a positive integer, got {repeat!r}")
        return repeat

    @staticmethod
    def _validate_command(name, inputs, outputs, command, constraints):
        """Ensure every static-command placeholder has a declared source."""
        placeholders: set[str] = set()
        constraint_placeholders: set[str] = set()
        for _literal, field_name, format_spec, conversion in Formatter().parse(command):
            if field_name is None:
                continue
            if field_name == "constraint":
                if format_spec:
                    constraint_placeholders.add(format_spec)
                else:
                    placeholders.add(field_name)
                continue
            if field_name == "tool":
                if not format_spec:
                    raise ValueError(
                        f"Command {name!r}: tool placeholder requires a program, "
                        "e.g. {tool:samtools}"
                    )
                continue
            contract = (
                _node_input_contract(name, field_name, inputs.specs[field_name])
                if field_name in inputs.specs
                else None
            )
            if contract is not None and contract.variadic:
                from necroflow.rule_call import _ShellArguments

                _ShellArguments.parse_spec(format_spec)
                if conversion is not None:
                    raise ValueError(
                        "tuple placeholders do not support !s, !r, or !a conversions"
                    )
            # Keep the top-level field name for advanced format expressions.
            placeholders.add(field_name.split(".", 1)[0].split("[", 1)[0])
        constraint_names = set(constraints) | {"threads"}
        all_names = (
            set(inputs.specs)
            | set(outputs.specs)
            | BUILTIN_COMMAND_PLACEHOLDERS
            | constraint_names
        )
        unknown = placeholders - all_names
        unknown_constraints = constraint_placeholders - constraint_names
        errors = []
        if unknown:
            errors.append(f"unknown placeholders: {sorted(unknown)}")
        if unknown_constraints:
            errors.append(
                f"unknown constraint placeholders: {sorted(unknown_constraints)}"
            )
        if errors:
            raise ValueError(f"Command {name!r}: " + "; ".join(errors))

    @property
    def resources(self) -> dict[str, int | float]:
        """Return numeric scheduler resources, `threads="all"` as the CPU count."""
        return self.resources_for(None)

    def resources_for(self, thread_cap: int | None) -> dict[str, int | float]:
        """Return numeric scheduler resources with one thread by default.

        `threads="all"` resolves to `thread_cap`, or to the default thread cap
        (the CPU count) when no run has bound one.
        """
        cap = default_thread_cap() if thread_cap is None else thread_cap
        result = {
            k: cap if k == "threads" and v == "all" else parse_resource(v)
            for k, v in self.constraints.items()
        }
        result.setdefault("threads", 1)
        return result

    def _validate_positional_inputs(self, pipeline, args: tuple[Any, ...]) -> None:
        """Validate positional Node, variadic, and hybrid values."""
        for (pname, contract), value in zip(self._pos_inputs, args):
            for position, parent in self._positional_parents(pname, contract, value):
                self._validate_parent(pipeline, position, parent, contract)

    def _positional_parents(
        self, pname: str, contract: _NodeInputContract, value: Any
    ) -> list[tuple[str, Any]]:
        """Return ``(position, value)`` pairs to check as parent Nodes.

        A hybrid input given a matching plain value has no parents.
        """
        name = self.__name__
        if not contract.variadic:
            if isinstance(value, Node):
                return [(pname, value)]
            if contract.hybrid and _matches_value_type(value, contract.element_type):
                return []
            expected = (
                _type_contract_name(contract.element_type)
                if contract.hybrid
                else "Node"
            )
            raise TypeError(
                f"{name}: {pname!r} expected {expected}, got {type(value).__name__!r}"
            )
        if not isinstance(value, contract.collection):
            raise TypeError(
                f"{name}: {pname!r} expected {contract.collection.__name__} of Nodes, "
                f"got {type(value).__name__!r}"
            )
        values = tuple(value)
        minimum = contract.many.min if contract.many is not None else 0
        maximum = contract.many.max if contract.many is not None else None
        if len(values) < minimum or (maximum is not None and len(values) > maximum):
            upper = "unbounded" if maximum is None else str(maximum)
            raise ValueError(
                f"{name}: {pname!r} expected between {minimum} and {upper} "
                f"Nodes, got {len(values)}"
            )
        return [(f"{pname}[{index}]", parent) for index, parent in enumerate(values)]

    def _validate_parent(
        self, pipeline, position: str, parent: Any, contract: _NodeInputContract
    ) -> None:
        """Check one parent is a Node of the declared type in this Pipeline's DAG."""
        name = self.__name__
        if not isinstance(parent, Node):
            raise TypeError(
                f"{name}: {position!r} expected Node, got {type(parent).__name__!r}"
            )
        if not _matches_node_type(type(parent), contract.element_type):
            got = type(parent).__name__ if type(parent) else "None"
            raise TypeError(
                f"{name}: {position!r} expected "
                f"{_type_contract_name(contract.element_type)}, got {got}"
            )
        if parent.rule_call.dag is not pipeline.dag:
            raise ValueError(f"{name}: {position!r} belongs to a different DAG")

    def _validate_config_values(self, config: dict[str, Any]) -> None:
        """Check supplied config values against runtime-checkable annotations."""
        name = self.__name__
        for key, value in config.items():
            if key not in self._kw_inputs:
                continue
            expected = self._kw_inputs[key]
            try:
                valid = isinstance(value, expected)
            except TypeError:
                valid = True
            if not valid:
                raise TypeError(
                    f"{name}: {key!r} expected {expected}, "
                    f"got {type(value).__name__!r}"
                )

    def _bind_call(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        """Bind call args/kwargs against the declared schema like a normal function call."""
        try:
            bound = self._signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise TypeError(f"{self.__name__}: {exc}") from exc
        bound.apply_defaults()
        return bound.arguments

    def _compile_outputs(
        self,
        pipeline,
        args: tuple[Any, ...],
        config: dict[str, Any],
        resource_requests: dict,
    ) -> list[Node]:
        """Compile and intern output Nodes from validated logical inputs."""
        node_inputs = {}
        input_values = {}
        for (name, contract), value in zip(self._pos_inputs, args):
            if contract.variadic or isinstance(value, Node):
                node_inputs[name] = tuple(value) if contract.variadic else value
            else:
                input_values[name] = value
        return Node.make_outputs(
            pipeline,
            self,
            NamedValues(node_inputs),
            NamedValues(input_values),
            config,
            self.command,
            self.outputs.specs,
            resource_requests=resource_requests,
            intern=not isinstance(self.command, Executable),
        )

    def _shape_outputs(self, nodes: list[Node]) -> _ReturnT:
        """Return one Node or the rule-specific named tuple of co-outputs."""
        if self._multi:
            assert self._return_type is not None
            value = self._return_type(*nodes)
        else:
            value = nodes[0]
        return cast(_ReturnT, value)

    @overload
    def __call__(self, *args: _Params.args, **kwargs: _Params.kwargs) -> _ReturnT: ...

    @overload
    def __call__(
        self, pipeline: Pipeline, /, *args: _Params.args, **kwargs: _Params.kwargs
    ) -> _ReturnT: ...

    def __call__(self, *args: Any, **kwargs: Any) -> _ReturnT:
        """Compile using an explicit Pipeline or the active workflow context."""
        if _current_build.get() is not None:
            raise RuntimeError(
                "commands cannot be called inside command declarations; compose them in a workflow"
            )
        pipeline, args = self._target_pipeline(args)
        pipeline._assert_open()
        bound = self._bind_call(args, kwargs)
        node_args, config = self._validated_inputs(pipeline, bound)
        resource_requests = self._resource_requests(pipeline, bound)
        nodes = self._compile_outputs(pipeline, node_args, config, resource_requests)
        if isinstance(self.command, Executable):
            nodes = self._construct(
                pipeline, nodes[0].rule_call, bound, resource_requests
            )
        return self._shape_outputs(nodes)

    def _target_pipeline(self, args: tuple) -> tuple[Pipeline, tuple]:
        """Split an explicit leading Pipeline off ``args`` or use the active one."""
        from necroflow.pipeline import Pipeline

        if args and isinstance(args[0], Pipeline):
            return args[0], args[1:]
        pipeline = _active_pipeline.get()
        if pipeline is None:
            raise RuntimeError(
                f"{self.__name__}: Command calls require an active @workflow or "
                "an explicit Pipeline as the first argument."
            )
        return pipeline, args

    def _validated_inputs(
        self, pipeline: Pipeline, bound: dict[str, Any]
    ) -> tuple[tuple, dict[str, Any]]:
        """Return validated positional Node arguments and keyword config values."""
        # Snapshot caller-owned lists; bodies receive their own correctly typed copy.
        for name, contract in self._pos_inputs:
            if (
                contract.variadic
                and contract.collection is list
                and isinstance(bound[name], list)
            ):
                bound[name] = list(bound[name])
        node_args = tuple(bound[name] for name, _contract in self._pos_inputs)
        config = {name: bound[name] for name in self._kw_inputs}
        self._validate_positional_inputs(pipeline, node_args)
        self._validate_config_values(config)
        return node_args, config

    def _resource_requests(
        self, pipeline: Pipeline, bound: dict[str, Any]
    ) -> dict[str, Any]:
        """Resolve declared constraints and bound resources against DAG caps."""
        requests = dict(self.constraints)
        requests.update(
            {
                name: resource_value(name, bound[name], self.resource_types.get(name))
                for name in self.resource_defaults
            }
        )
        requests = pipeline.dag.resource_requests(self, requests)
        if isinstance(self.command, Executable) and requests.get("threads") == "all":
            raise ValueError(
                "executable commands require concrete threads; replace 'all' with an integer"
            )
        return requests

    def _construct(
        self,
        pipeline: Pipeline,
        call: RuleCall,
        bound: dict[str, Any],
        resource_requests: dict[str, Any],
    ) -> list[Node]:
        """Run the executable body, validate its template, and intern the call."""
        assert isinstance(self.command, Executable)
        execution_bound = inspect.BoundArguments(
            self._signature,
            {
                **bound,
                **{name: resource_requests[name] for name in self.resource_defaults},
            },
        )
        call.command = Construction(self.command, call).execute(execution_bound)
        _container, template = split_prefix(call.command, self.container_inputs)
        if not template.strip():
            raise ValueError("shell container command body is empty")
        self._validate_command(
            self.__name__, self.inputs, self.outputs, template, resource_requests
        )
        canonical = pipeline.dag.intern(call)
        return [canonical.output_nodes[name] for name in self.outputs.specs]


def _decorated_input_defaults(fn: Callable, input_names: set[str]) -> dict[str, Any]:
    """Return Python defaults belonging to annotated rule inputs."""
    import inspect

    parameters = inspect.signature(fn).parameters
    return {
        name: parameter.default
        for name, parameter in parameters.items()
        if name in input_names and parameter.default is not inspect.Parameter.empty
    }


@overload
def command(
    fn: Callable[_Params, _ReturnT], /, *, repeat: int = 1, **constraints
) -> Command[_Params, _ReturnT]: ...


@overload
def command(
    fn: None = None, /, *, repeat: int = 1, **constraints
) -> Callable[[Callable[_Params, _ReturnT]], Command[_Params, _ReturnT]]: ...


def command(fn=None, /, *, repeat: int = 1, **constraints):
    """Declare executable Python with a fixed outputs prefix and one shell call."""
    removed_options = {"cmd", "name", "doc"} & constraints.keys()
    if removed_options:
        raise TypeError(
            f"removed command options: {sorted(removed_options)}; use @command"
        )
    if fn is not None and not inspect.isfunction(fn):
        raise TypeError("Use @command with outputs(...) and shell(...) in the body")

    def decorate(fn):
        parsed = parse_declaration(fn)
        return Command._create(
            name=parsed.name,
            inputs=Inputs(**parsed.inputs),
            outputs=Outputs(**parsed.outputs),
            command=parsed.command,
            resource_defaults=parsed.resources,
            resource_types=parsed.resource_types,
            constraints=Constraints(**constraints) if constraints else None,
            info=parsed.info,
            repeat=repeat,
            input_defaults=_decorated_input_defaults(fn, set(parsed.inputs)),
            signature=inspect.signature(fn),
            location=_qualified_name(fn),
        )

    return decorate if fn is None else decorate(fn)


def _make_text_file_rule(
    name: str,
    output: type,
    *,
    input_name: str,
    encoding: str,
    output_name: str | None,
    info: str | None,
    signature: inspect.Signature | None = None,
) -> Command[..., Node]:
    """Build the internal materializer-backed text-file Command."""
    if input_name in BUILTIN_COMMAND_PLACEHOLDERS:
        raise ValueError(f"text_file input_name {input_name!r} is reserved")
    if not _is_nodetype(output):
        raise TypeError(f"text_file output must be a Node, got {output!r}")
    oname = output_name or _pascal_to_snake(output.__name__)
    recipe = (
        f"necroflow.text_file/v1:encoding={encoding}:"
        f"input={input_name}:output={oname}"
    )

    def materializer(call, log) -> None:
        """Write the configured text value to the compiled output path."""
        call.output_nodes[oname].path.write_text(
            call.config[input_name], encoding=encoding
        )

    return Command._create(
        name=name,
        inputs=Inputs(**{input_name: str}),
        outputs=Outputs(**{oname: output}),
        command=None,
        info=info or f"Write {input_name!r} to {output.__name__}.",
        recipe_identity=recipe,
        materializer=materializer,
        signature=signature,
        location=f"necroflow.text_file:{_qualified_name(output)}",
    )


def text_file_rule(
    name: str,
    output: type,
    *,
    input_name: str = "text",
    encoding: str = "utf-8",
    output_name: str | None = None,
) -> Command[..., Node]:
    """Return a built-in rule that writes a string config value to a file."""
    return _make_text_file_rule(
        name,
        output,
        input_name=input_name,
        encoding=encoding,
        output_name=output_name,
        info=None,
    )


def text_file(
    output: type[_OutputT],
    text: str,
    *,
    encoding: str = "utf-8",
    pipeline: Pipeline | None = None,
) -> _OutputT:
    """Register a typed text artifact in the active workflow.

    Use ``text_file(Config, text)`` inside a workflow, or supply ``pipeline=P``
    explicitly. The generated ``text_file_<TypeName>`` rule writes the exact
    text during execution, using the existing cached materializer. Type identity,
    filename, encoding, and text determine identity; labels and call sites do not.
    Construction creates no filesystem entries.
    """
    from necroflow.pipeline import Pipeline

    if not _is_nodetype(output):
        raise TypeError(f"text_file output must be a Node subclass, got {output!r}")
    if pipeline is None:
        pipeline = _active_pipeline.get()
    if pipeline is None:
        raise RuntimeError("text_file requires an active @workflow or pipeline=P")
    if not isinstance(pipeline, Pipeline):
        raise TypeError("text_file pipeline must be a Pipeline")
    rule = text_file_rule(
        f"text_file_{output.__name__}", output, encoding=encoding, output_name="file"
    )
    return cast(_OutputT, rule(pipeline, text=text))


def _make_symlink_file_rule(
    name: str,
    output: type,
    *,
    path_arg: str,
    output_name: str | None,
    info: str | None,
    signature: inspect.Signature | None = None,
) -> Command[..., Node]:
    """Build the internal shell-backed external-file symlink Command."""
    if path_arg in BUILTIN_COMMAND_PLACEHOLDERS:
        raise ValueError(f"symlink_file path_arg {path_arg!r} is reserved")
    if not _is_nodetype(output):
        raise TypeError(f"symlink_file output must be a Node, got {output!r}")
    oname = output_name or _pascal_to_snake(output.__name__)
    rule = Command._create(
        name=name,
        inputs=Inputs(**{path_arg: str}),
        outputs=Outputs(**{oname: output}),
        command=f'ln -s "$(realpath {{{path_arg}}})" {{{oname}}}',
        info=info or f"Symlink an external file into {output.__name__}.",
        signature=signature,
        location=f"necroflow.symlink_file:{_qualified_name(output)}",
    )
    # Lets `run --preflight` find the external path this rule links to.
    rule.external_path_arg = path_arg
    return rule


def symlink_file_rule(
    name: str,
    output: type,
    *,
    path_arg: str = "path",
    output_name: str | None = None,
) -> Command[..., Node]:
    """Return a rule that symlinks an external path into the output tree."""
    return _make_symlink_file_rule(
        name,
        output,
        path_arg=path_arg,
        output_name=output_name,
        info=None,
    )


def symlink(
    output: type[_OutputT],
    path: str | os.PathLike[str],
    *,
    pipeline: Pipeline | None = None,
) -> _OutputT:
    """Ingest an external path as a typed artifact in the active workflow.

    Use ``symlink(Fastq, path)`` inside a workflow, or supply ``pipeline=P``
    explicitly. A generated ``symlink_<TypeName>`` rule uses the existing symlink
    execution and content tracking. Type identity and path determine the call;
    labels and call sites do not. Construction creates no filesystem entries.
    """
    from necroflow.pipeline import Pipeline

    if not _is_nodetype(output):
        raise TypeError(f"symlink output must be a Node subclass, got {output!r}")
    if pipeline is None:
        pipeline = _active_pipeline.get()
    if pipeline is None:
        raise RuntimeError("symlink requires an active @workflow or pipeline=P")
    if not isinstance(pipeline, Pipeline):
        raise TypeError("symlink pipeline must be a Pipeline")
    value = os.fspath(path)
    if not isinstance(value, str):
        raise TypeError("symlink path must be a string or a text PathLike")
    rule = symlink_file_rule(f"symlink_{output.__name__}", output, output_name="file")
    return cast(_OutputT, rule(pipeline, path=value))
