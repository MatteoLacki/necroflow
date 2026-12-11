"""Tests for dependency graph serialization."""

import re

from necroflow import DAG, Node, Pipeline
from necroflow.rules import Inputs, Outputs, Command


class A(Node):
    filename = "a.txt"


class B(Node):
    filename = "b.txt"


class C(Node):
    filename = "c.txt"


class D(Node):
    filename = "d.txt"


MAKE_A = Command._create("make_a", Inputs(value=str), Outputs(a=A), "touch {a}")
MAKE_B = Command._create("make_b", Inputs(a=A), Outputs(b=B), "touch {b}")
MAKE_C = Command._create("make_c", Inputs(a=A), Outputs(c=C), "touch {c}")
MAKE_D = Command._create("make_d", Inputs(b=B, c=C), Outputs(d=D), "touch {d}")


def _diamond(nodes_dir):
    pipeline = Pipeline(DAG(nodes_dir))
    pipeline.a = MAKE_A(pipeline, value="x")
    pipeline.b = MAKE_B(pipeline, pipeline.a)
    pipeline.c = MAKE_C(pipeline, pipeline.a)
    pipeline.d = MAKE_D(pipeline, pipeline.b, pipeline.c)
    return pipeline


def _labelled_graph(dot: str) -> tuple[list[str], set[tuple[str, str]]]:
    """Return DOT node labels in order and edges as (parent, child) labels."""
    labels = dict(re.findall(r'^\s*"([^"]+)" \[label="([^"]+)"\];$', dot, re.M))
    edges = re.findall(r'^\s*"([^"]+)" -> "([^"]+)";$', dot, re.M)
    return list(labels.values()), {(labels[a], labels[b]) for a, b in edges}


DIAMOND = (
    ["make_a[A:a]", "make_b[B:b]", "make_c[C:c]", "make_d[D:d]"],
    {
        ("make_a[A:a]", "make_b[B:b]"),
        ("make_a[A:a]", "make_c[C:c]"),
        ("make_b[B:b]", "make_d[D:d]"),
        ("make_c[C:c]", "make_d[D:d]"),
    },
)


def test_pipeline_renders_dot(tmp_path):
    """Text rendering must be Graphviz DOT with parent-to-child edges."""
    pipeline = _diamond(tmp_path)

    rendered = str(pipeline)

    assert rendered.startswith("digraph necroflow {\n")
    assert rendered.endswith("\n}")
    assert _labelled_graph(rendered) == DIAMOND


def test_success_writes_ancestor_graph_as_dot(tmp_path):
    """Successful calls must store their ancestor graph as .rip/graph.dot."""
    pipeline = _diamond(tmp_path)
    pipeline.finish()
    pipeline.dag.require([pipeline.d])

    pipeline.dag.run()

    rip = pipeline.d.path.parent / ".rip"
    assert (rip / "graph.dot").read_text() == str(pipeline) + "\n"
    assert not (rip / "graph.tgf").exists()


MAKE_PAIR = Command._create(
    "make_pair", Inputs(a=A), Outputs(b=B, c=C), "touch {b} {c}"
)


def test_ancestor_graph_lists_every_co_output(tmp_path):
    """A multi-output call's graph.dot must show all of its outputs.

    The graph is per RuleCall, the unit that ran; starting it from the first
    output alone silently dropped the sibling outputs.
    """
    pipeline = Pipeline(DAG(tmp_path))
    pipeline.a = MAKE_A(pipeline, value="x")
    pipeline.b, pipeline.c = MAKE_PAIR(pipeline, pipeline.a)
    pipeline.finish()
    pipeline.dag.require([pipeline.b])

    pipeline.dag.run()

    graph = (pipeline.b.rule_call.metadata_dir / "graph.dot").read_text()
    assert _labelled_graph(graph) == (
        ["make_a[A:a]", "make_pair[B:b]", "make_pair[C:c]"],
        {("make_a[A:a]", "make_pair[B:b]"), ("make_a[A:a]", "make_pair[C:c]")},
    )
    assert "subgraph" in graph


def test_graph_labels_show_resource_overrides(tmp_path):
    """Graphs must show requests selected by the resource file."""
    from necroflow import Constraints

    rule = Command._create(
        "override", Inputs(), Outputs(a=A), "touch {a}", Constraints(threads=1)
    )
    pipeline = Pipeline(DAG(tmp_path, resources={"override": {"threads": 7}}))
    pipeline.a = rule(pipeline)
    assert "threads=7" in str(pipeline)
    assert "threads=1" not in str(pipeline)
