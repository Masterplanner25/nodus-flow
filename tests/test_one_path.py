"""#4: a run follows one path, and never silently drops a branch. A node with
several unconditional outgoing edges is refused when the definition is built;
several enabled edges at run time fail the run."""
import pytest

from nodus_flow import (
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, FlowStatus, InMemoryRunStore,
    SchedulerEngine, WorkflowWaitSignal,
)


def drain(scheduler):
    while (item := scheduler.pop()) is not None:
        item[1]()


class Mark:
    def __init__(self, name, seen, result=None):
        self.name, self.seen, self.result = name, seen, result

    async def execute(self, ctx):
        self.seen.append(self.name)
        return dict(self.result or {})


def _run(definition, handlers):
    store, scheduler = InMemoryRunStore(), SchedulerEngine()
    executor = FlowExecutor(scheduler, run_store=store, handler_registry=handlers)
    run_id = executor.start(definition, {}, "u")
    drain(scheduler)
    return store.get(run_id), scheduler


def test_two_unconditional_edges_are_refused_at_construction():
    # The issue's reproduction: through 0.2.0 this ran a, b, dropped c, and
    # reported completed.
    with pytest.raises(ValueError, match=r"node 'a' has 2 unconditional outgoing edges \(b, c\)"):
        FlowDefinition("fan", nodes=[FlowNode(k, k) for k in "abc"],
                       edges=[FlowEdge("a", "b"), FlowEdge("a", "c")])


def test_overlapping_conditions_fail_the_run_instead_of_dropping_a_branch():
    seen = []
    d = FlowDefinition("cond", nodes=[FlowNode(k, k) for k in "abc"],
                       edges=[FlowEdge("a", "b", condition="urgent"),
                              FlowEdge("a", "c", condition="paid")])
    handlers = {"a": Mark("a", seen, {"urgent": True, "paid": True}),
                "b": Mark("b", seen), "c": Mark("c", seen)}
    run, scheduler = _run(d, handlers)
    assert seen == ["a"]                     # neither branch silently chosen
    assert run.status == FlowStatus.FAILED
    assert run.error == "node 'a': 2 outgoing edges are enabled (b, c); exactly one may be"
    assert run.current_node == "a"
    assert scheduler.queue_depth() == 0


def test_exactly_one_enabled_condition_is_followed():
    seen = []
    d = FlowDefinition("cond", nodes=[FlowNode(k, k) for k in "abc"],
                       edges=[FlowEdge("a", "b", condition="urgent"),
                              FlowEdge("a", "c", condition="paid")])
    run, _ = _run(d, {"a": Mark("a", seen, {"paid": True}),
                      "b": Mark("b", seen), "c": Mark("c", seen)})
    assert seen == ["a", "c"] and run.status == FlowStatus.COMPLETED


def test_no_enabled_edge_ends_the_run():
    seen = []
    d = FlowDefinition("cond", nodes=[FlowNode(k, k) for k in "ab"],
                       edges=[FlowEdge("a", "b", condition="never")])
    run, _ = _run(d, {"a": Mark("a", seen), "b": Mark("b", seen)})
    assert seen == ["a"] and run.status == FlowStatus.COMPLETED


def test_the_wait_path_uses_the_same_rule():
    class Wait:
        async def execute(self, ctx):
            raise WorkflowWaitSignal("go")

    d = FlowDefinition("w", nodes=[FlowNode("w", "w"), FlowNode("b", "b"), FlowNode("c", "c")],
                       edges=[FlowEdge("w", "b", condition="x"), FlowEdge("w", "c", condition="y")])
    store, scheduler = InMemoryRunStore(), SchedulerEngine()
    ex = FlowExecutor(scheduler, run_store=store, handler_registry={"w": Wait()})
    run_id = ex.start(d, {"x": True, "y": True}, "u")
    drain(scheduler)
    run = store.get(run_id)
    # Through 0.2.0 it waited and would have resumed into b, dropping c.
    assert run.status == FlowStatus.FAILED and "exactly one may be" in run.error
    assert scheduler.notify_event("go") == 0


def test_one_unconditional_edge_with_others_conditional_is_allowed_to_build():
    FlowDefinition("ok", nodes=[FlowNode(k, k) for k in "abc"],
                   edges=[FlowEdge("a", "b"), FlowEdge("a", "c", condition="z")])
