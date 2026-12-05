"""A call's recipe is recorded in `.rip` and compared before reuse."""

import logging
import sys

import necroflow as nf
from necroflow import DAG, Pipeline
from necroflow.executor import run
from necroflow.planning import Verdict, plan_execution


class Text(nf.Node):
    filename = "text.txt"


class Ordered(nf.Node):
    filename = "ordered.txt"


TOOL = "cat"


@nf.command
def make_text(value: str):
    text = nf.outputs(Text)
    nf.shell("printf %s {value} > {text}")
    return text


@nf.command
def order(text: Text):
    result = nf.outputs(Ordered)
    nf.shell(TOOL + " {text} > {result}")
    return result


@nf.command
def order_by_path(text: Text):
    result = nf.outputs(Ordered)
    nf.shell(f"cat {text.path} > {result.path}")
    return result


def _pipeline(tmp_path, rule=order):
    P = Pipeline(DAG(tmp_path))
    P.text = make_text(P, value="abc")
    P.result = rule(P, P.text)
    P.finish()
    P.dag.require(P.sinks())
    return P


def test_recipe_is_recorded_after_a_run(tmp_path):
    P = _pipeline(tmp_path)
    run(P.dag)

    recorded = P.result.rule_call.read_recipe()

    assert recorded == P.result.rule_call.recipe()
    assert recorded["template"] == "cat {text} > {result}"
    assert recorded["parameters"] == ["text"]


def test_changed_template_reruns_the_call_in_place(tmp_path, monkeypatch, caplog):
    """A helper value changes the template, not the body: same folder, rerun."""
    first = _pipeline(tmp_path)
    run(first.dag)
    folder = first.result.rule_call.relative_path

    monkeypatch.setattr(sys.modules[__name__], "TOOL", "rev")
    second = _pipeline(tmp_path)
    key = second.result.rule_call.relative_path
    plan = plan_execution(second.dag)

    assert key == folder
    assert plan.verdicts[key] is Verdict.STALE
    (reason,) = plan.reasons[key]
    assert reason == {
        "kind": "recipe_changed",
        "changes": {
            "template": {
                "before": "cat {text} > {result}",
                "after": "rev {text} > {result}",
            }
        },
    }
    with caplog.at_level(logging.INFO, logger="necroflow"):
        run(second.dag)
    assert "structure of the call changed" in caplog.text
    assert second.result.path.read_text().strip() == "cba"
    assert plan_execution(_pipeline(tmp_path).dag).verdicts[key] is Verdict.UP_TO_DATE


def test_moving_the_node_store_keeps_baked_in_paths_up_to_date(tmp_path):
    """An f-string `{text.path}` bakes in the node store, recorded as `<nodes>`."""
    first = _pipeline(tmp_path / "before", order_by_path)
    run(first.dag)
    recorded = first.result.rule_call.read_recipe()["template"]
    assert recorded.startswith("cat <nodes>/make_text/")
    assert str(tmp_path) not in recorded

    (tmp_path / "before").rename(tmp_path / "after")
    moved = _pipeline(tmp_path / "after", order_by_path)
    plan = plan_execution(moved.dag)

    assert str(tmp_path / "after") in moved.result.rule_call.command
    assert set(plan.verdicts.values()) == {Verdict.UP_TO_DATE}
