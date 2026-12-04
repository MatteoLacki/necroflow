from __future__ import annotations

from pathlib import Path

from necroflow.tgf import _node_label, render_dot, render_tgf
from necroflow.nodes import Node
from necroflow.rule_call import RuleCall, ancestor_call_keys
from necroflow.rules import parse_resource
from necroflow.resources import ResourcePolicy


class DAG:
    """Shared registry and executor for canonical content-addressed rule calls."""

    def __init__(self, outdir, *, resources=None):
        self.resource_policy = ResourcePolicy(resources)
        self._calls: dict[Path, RuleCall] = {}
        self._nodes: dict[Path, Node] = {}
        self._node_positions: dict[Path, int] = {}
        self._required: set[Path] = set()
        self._labels_by_path: dict[Path, set[str]] = {}
        self.outdir = Path(outdir).expanduser().resolve()
        self.last_execution_report = None

    @property
    def nodes_dir(self) -> Path:
        return self.outdir

    @property
    def calls(self) -> dict[Path, RuleCall]:
        return self._calls

    def resource_requests(self, rule, requests: dict) -> dict:
        """Apply invocation policy before identity-based interning."""
        return self.resource_policy.apply(rule, requests)

    def validate_resources(self) -> None:
        """Reject unmatched override rules after all workflows are compiled."""
        self.resource_policy.validate()

    def intern(self, call: RuleCall) -> RuleCall:
        """Return the canonical RuleCall for this relative call path."""
        existing = self._calls.get(call.relative_path)
        if existing is not None:
            if (
                existing.rule.resource_defaults or call.rule.resource_defaults
            ) and existing.resource_requests != call.resource_requests:
                raise ValueError(
                    f"conflicting resource requests for {call.relative_path}: "
                    f"{existing.resource_requests} versus {call.resource_requests}; "
                    "use a resource-file override to select one request"
                )
            expected = {
                name: (type(node), node.relative_path)
                for name, node in existing.output_nodes.items()
            }
            candidate = {
                name: (type(node), node.relative_path)
                for name, node in call.output_nodes.items()
            }
            if candidate != expected:
                raise ValueError(
                    f"two rules named {call.rule.__name__!r} at location "
                    f"{call.rule.location!r} declare different outputs for "
                    f"{call.relative_path}; give one of them another name"
                )
            if existing.recipe() != call.recipe():
                raise ValueError(
                    f"two rules named {call.rule.__name__!r} at location "
                    f"{call.rule.location!r} run different recipes for "
                    f"{call.relative_path}; give one of them another name"
                )
            return existing
        self._calls[call.relative_path] = call
        for node in call.output_nodes.values():
            if node.relative_path in self._nodes:
                raise ValueError(f"duplicate output path: {node.relative_path}")
            self._node_positions[node.relative_path] = len(self._nodes)
            self._nodes[node.relative_path] = node
        return call

    def require(self, nodes) -> None:
        """Add canonical Nodes to the set requested for execution."""
        for node in nodes:
            if not isinstance(node, Node):
                raise TypeError(
                    f"DAG requirements must be Nodes, got {type(node).__name__}"
                )
            if node.rule_call.dag is not self:
                raise ValueError("required Node belongs to a different DAG")
            self._required.add(node.relative_path)

    def _record_binding(self, node: Node, label: str) -> None:
        """Record one qualified Pipeline label as DAG-wide diagnostic metadata."""
        self._labels_by_path.setdefault(node.relative_path, set()).add(label)

    def labels_for(self, node: Node) -> tuple[str, ...]:
        """Return distinct labels recorded across all Pipelines for a Node.

        These labels are DAG-wide diagnostic metadata, not authoritative
        names for any particular Pipeline. They are sorted for deterministic
        display and may contain several aliases when Pipelines bind the same
        canonical Node under different names.
        """
        return tuple(sorted(self._labels_by_path.get(node.relative_path, set())))

    def label_for(self, node: Node) -> str | None:
        """Return the Node's sole DAG-wide label, or ``None`` if ambiguous.

        This is a best-effort display helper for execution events and
        diagnostics that lack Pipeline context. It deliberately refuses to
        choose arbitrarily when :meth:`labels_for` finds zero or several
        distinct labels.
        """
        labels = self.labels_for(node)
        return labels[0] if len(labels) == 1 else None

    def in_registration_order(self, nodes) -> list[Node]:
        """Return these Nodes in the order this DAG registered them."""
        return sorted(nodes, key=lambda node: self._node_positions[node.relative_path])

    @property
    def nodes(self) -> list:
        return list(self._nodes.values())

    @property
    def required_nodes(self) -> list:
        return [n for path, n in self._nodes.items() if path in self._required]

    @property
    def required_call_keys(self) -> set[Path]:
        """Return required RuleCall keys, including every ancestor call."""
        return ancestor_call_keys(node.rule_call for node in self.required_nodes)

    def bind_thread_cap(self, cap: int) -> None:
        """Resolve every `threads="all"` declaration against this thread cap."""
        for call in self._calls.values():
            call.bind_thread_cap(cap)

    def __repr__(self) -> str:
        return str(self)

    def _graph_label(self):
        required_paths = {n.relative_path for n in self.required_nodes}

        def label(node: Node) -> str:
            return _node_label(node) + (
                " [required]" if node.relative_path in required_paths else ""
            )

        return label

    def __str__(self) -> str:
        return render_tgf(self.nodes, label=self._graph_label())

    def to_dot(self) -> str:
        """Render the DAG as Graphviz DOT text, labelled like `str(dag)`."""
        return render_dot(self.nodes, label=self._graph_label())

    def save(self, path) -> None:
        """Write the DAG in Trivial Graph Format."""
        Path(path).write_text(str(self) + "\n", encoding="utf-8")

    def run(self, **kwargs):
        """Run `necroflow.executor.run(self, **kwargs)`; keep its report.

        The executor builds on the DAG, so this convenience imports it lazily
        rather than making the registry depend on execution.
        """
        from necroflow.executor import run

        self.last_execution_report = run(self, **kwargs)
        return self.last_execution_report
