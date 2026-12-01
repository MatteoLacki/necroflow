"""Parse rule declarations without executing their bodies."""

from __future__ import annotations

import ast
import builtins
import inspect
import textwrap
from dataclasses import dataclass
from types import ModuleType
from typing import Annotated, Any, cast, get_args, get_origin

from necroflow.construction import Executable
from necroflow.resources import is_resource, resource_value


@dataclass(frozen=True)
class Declaration:
    name: str
    inputs: dict
    outputs: dict
    resources: dict
    resource_types: dict
    info: str | None
    command: Executable


def _resolve_reference(expr, namespace):
    """Resolve names and module attributes without evaluating Python expressions."""
    if isinstance(expr, ast.Name):
        return namespace.get(expr.id, vars(builtins).get(expr.id))
    if isinstance(expr, ast.Attribute):
        owner = _resolve_reference(expr.value, namespace)
        if isinstance(owner, ModuleType):
            return vars(owner).get(expr.attr)
    return None


def parse_declaration(fn) -> Declaration:
    """Parse an executable rule's signature, fixed outputs prefix, and body identity."""
    rule_name = fn.__name__
    captured = inspect.getclosurevars(fn).nonlocals
    namespace = dict(fn.__globals__)
    namespace.update(captured)

    inputs, resources, resource_types = _parse_signature(
        rule_name, inspect.signature(fn), namespace
    )
    body = _function_body(fn)
    _check_executable(fn, captured)
    groups, declarations = _parse_outputs(rule_name, body[:-1], namespace)
    outputs = _returned_outputs(rule_name, body[-1].value, declarations)
    if set(inputs) & set(outputs) or set(resources) & set(outputs):
        raise ValueError(f"rule {rule_name!r}: input/resource and output names overlap")

    # Hash executable logic, not defaults/decorators or a resource-dependent template.
    tree = ast.dump(ast.Module(body=body, type_ignores=[]), include_attributes=False)
    info = fn.__doc__.strip() if fn.__doc__ else None
    return Declaration(
        rule_name,
        inputs,
        outputs,
        resources,
        resource_types,
        info,
        Executable(fn, tuple(groups), tree),
    )


def _parse_signature(rule_name, signature, namespace):
    """Split annotated parameters into inputs and resources with parsed defaults."""
    parameters = signature.parameters
    missing_annotations = [
        name
        for name, parameter in parameters.items()
        if parameter.annotation is inspect.Parameter.empty
    ]
    if missing_annotations:
        raise TypeError(
            f"rule {rule_name!r}: inputs missing type annotations: "
            f"{missing_annotations!r}"
        )
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
        raise TypeError(
            f"rule {rule_name!r}: **kwargs declarations are unsupported; use explicit parameters"
        )

    inputs = {}
    resources = {}
    resource_types = {}
    for name, parameter in parameters.items():
        ann = parameter.annotation
        if isinstance(ann, str):
            ann = eval(ann, namespace)  # noqa: PGH001
        if parameter.kind is inspect.Parameter.VAR_POSITIONAL:
            ann = _variadic_annotation(rule_name, name, ann)
        if is_resource(ann):
            kind = _resource_kind(rule_name, name, ann)
            if parameter.default is inspect.Parameter.empty:
                raise TypeError(
                    f"rule {rule_name!r}: resource {name!r} needs a default"
                )
            resource_types[name] = kind
            resources[name] = resource_value(name, parameter.default, kind)
        else:
            inputs[name] = ann
    return inputs, resources, resource_types


def _variadic_annotation(rule_name, name, ann):
    """Rewrite a `*name: Node` element annotation as `tuple[Node, ...]`."""
    from necroflow.nodes import _is_nodetype
    from necroflow.rules import _is_nodetype_union

    base, metadata = ann, ()
    if get_origin(ann) is Annotated:
        base, *metadata = get_args(ann)
    if not (_is_nodetype(base) or _is_nodetype_union(base)):
        raise TypeError(
            f"rule {rule_name!r}: *{name} must annotate each argument with a Node type or Node union"
        )
    variadic: Any = tuple[base, ...]
    return Annotated[variadic, *metadata] if metadata else variadic


def _resource_kind(rule_name, name, ann):
    """Return the quantity type of a `Resource[...]` annotation."""
    kind = get_args(ann)[0]
    if kind not in (int, float, str):
        raise TypeError(
            f"rule {rule_name!r}: Resource supports int, float, or str quantities"
        )
    if name == "threads" and kind is not int:
        raise TypeError("threads must use Resource[int]")
    return kind


def _function_body(fn) -> list[ast.stmt]:
    """Return body statements after the docstring, ending in a value return."""
    rule_name = fn.__name__
    try:
        func_tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        func_def = next(
            node
            for node in ast.walk(func_tree)
            if isinstance(node, ast.FunctionDef) and node.name == rule_name
        )
    except (OSError, StopIteration) as exc:
        raise ValueError(
            f"rule {rule_name!r}: cannot inspect declaration source"
        ) from exc

    body = list(func_def.body)
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        body = body[1:]
    if not body or not isinstance(body[-1], ast.Return) or body[-1].value is None:
        raise ValueError(
            f"rule {rule_name!r}: declaration must end with return output_name"
        )
    return body


def _check_executable(fn, captured):
    """Reject bodies that cannot run at construction or hide unhashed state."""
    from necroflow.nodes import _is_nodetype
    from necroflow.rules import outputs

    if (
        inspect.iscoroutinefunction(fn)
        or inspect.isgeneratorfunction(fn)
        or inspect.isasyncgenfunction(fn)
    ):
        raise TypeError(
            "command declarations must be synchronous non-generator functions"
        )
    hidden = {
        name
        for name, value in captured.items()
        if not _is_nodetype(value) and value is not outputs
    }
    if hidden:
        raise TypeError(f"command captures undeclared closure values: {sorted(hidden)}")


def _parse_outputs(rule_name, statements, namespace):
    """Parse the leading `name = outputs(Node)` prefix into groups and types."""
    from necroflow.nodes import _is_nodetype
    from necroflow.rules import outputs

    def calls_outputs(node):
        return (
            isinstance(node, ast.Call)
            and _resolve_reference(node.func, namespace) is outputs
        )

    groups = []
    declarations = {}
    for position, stmt in enumerate(statements):
        if not (
            isinstance(stmt, ast.Assign)
            and len(stmt.targets) == 1
            and isinstance(stmt.targets[0], (ast.Name, ast.Tuple))
            and calls_outputs(stmt.value)
        ):
            if not declarations:
                raise ValueError(
                    f"rule {rule_name!r}: body may contain only "
                    "name = outputs(Node) declarations before the final return"
                )
            # Remaining statements are ordinary Python, but outputs stay fixed.
            if any(
                calls_outputs(n)
                for remaining in statements[position:]
                for n in ast.walk(remaining)
            ):
                raise ValueError(
                    "outputs() declarations must be an unconditional top-level prefix"
                )
            break
        call = cast(ast.Call, stmt.value)
        target = stmt.targets[0]
        targets = target.elts if isinstance(target, ast.Tuple) else [target]
        if (
            not call.args
            or call.keywords
            or len(targets) != len(call.args)
            or not all(isinstance(item, ast.Name) for item in targets)
            or (isinstance(target, ast.Tuple) and len(targets) == 1)
        ):
            raise ValueError(
                f"rule {rule_name!r}: outputs() requires one name per positional Node; "
                "use name = outputs(Type) or a, b = outputs(A, B)"
            )
        names = [cast(ast.Name, item).id for item in targets]
        groups.append(tuple(names))
        for output_name, type_expr in zip(names, call.args):
            output_type = _resolve_reference(type_expr, namespace)
            if output_type is None:
                raise ValueError(
                    f"rule {rule_name!r}: outputs() argument must be a concrete Node name"
                )
            if not _is_nodetype(output_type):
                raise TypeError(
                    f"rule {rule_name!r}: output {output_name!r} must be a "
                    f"Node, got {output_type!r}"
                )
            if output_name in declarations:
                raise ValueError(
                    f"rule {rule_name!r}: duplicate output declaration {output_name!r}"
                )
            declarations[output_name] = output_type
    return groups, declarations


def _returned_outputs(rule_name, body_return, declarations):
    """Order declared outputs by the final return, which must name each once."""
    if isinstance(body_return, ast.Subscript):
        raise ValueError(
            f"rule {rule_name!r}: Type[name] output syntax was removed; use "
            "name = outputs(Type) followed by return name"
        )
    items = body_return.elts if isinstance(body_return, ast.Tuple) else [body_return]
    if not items or not all(isinstance(item, ast.Name) for item in items):
        raise ValueError(
            f"rule {rule_name!r}: final return must contain only declared output names"
        )
    returned_names = [cast(ast.Name, item).id for item in items]
    if len(returned_names) != len(set(returned_names)):
        raise ValueError(
            f"rule {rule_name!r}: each output must be returned exactly once"
        )
    undeclared = [name for name in returned_names if name not in declarations]
    unused = [name for name in declarations if name not in returned_names]
    if undeclared or unused:
        details = []
        if undeclared:
            details.append(f"undeclared outputs returned: {undeclared}")
        if unused:
            details.append(f"declared outputs not returned: {unused}")
        raise ValueError(f"rule {rule_name!r}: " + "; ".join(details))
    return {name: declarations[name] for name in returned_names}
