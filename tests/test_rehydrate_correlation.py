"""#7: a rehydrated wait keeps its correlation ID, so after a restart only the
event it was waiting for resumes the run."""
from nodus_flow import (
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, FlowRehydrator, FlowStatus,
    InMemoryRunStore, SchedulerEngine, WorkflowWaitSignal,
)


def drain(scheduler):
    while (item := scheduler.pop()) is not None:
        item[1]()


class Mark:
    def __init__(self, seen):
        self.seen = seen

    async def execute(self, ctx):
        self.seen.append("ship")
        return {"shipped": True}


class Wait:
    def __init__(self, correlation_id):
        self.correlation_id = correlation_id

    async def execute(self, ctx):
        raise WorkflowWaitSignal("approval", correlation_id=self.correlation_id)


DEF = FlowDefinition("w", nodes=[FlowNode("w", "wait"), FlowNode("s", "ship")],
                     edges=[FlowEdge("w", "s")])


def _wait_then_restart(correlation_id):
    seen, store = [], InMemoryRunStore()
    s1 = SchedulerEngine()
    ex1 = FlowExecutor(s1, run_store=store,
                       handler_registry={"wait": Wait(correlation_id), "ship": Mark(seen)})
    run_id = ex1.start(DEF, {}, "u")
    drain(s1)
    assert store.get(run_id).waiting_correlation_id == correlation_id
    # Restart: a fresh scheduler and executor over the same store.
    s2 = SchedulerEngine()
    ex2 = FlowExecutor(s2, run_store=store, handler_registry={"ship": Mark(seen)})
    assert FlowRehydrator(store, s2, lambda r: ex2.resume(r, DEF)).rehydrate() == 1
    return seen, store, s2, run_id


def test_another_correlation_does_not_resume_a_rehydrated_run():
    seen, store, s2, run_id = _wait_then_restart("order-1")
    # Through 0.2.0: fired 1, and the run shipped on order 2's approval.
    assert s2.notify_event("approval", "order-2") == 0
    drain(s2)
    assert seen == [] and store.get(run_id).status == FlowStatus.WAITING


def test_its_own_correlation_resumes_it():
    seen, store, s2, run_id = _wait_then_restart("order-1")
    assert s2.notify_event("approval", "order-1") == 1
    drain(s2)
    run = store.get(run_id)
    assert seen == ["ship"] and run.status == FlowStatus.COMPLETED
    assert run.waiting_for is None and run.waiting_correlation_id is None


def test_a_wait_without_correlation_still_matches_any_event_of_its_type():
    seen, store, s2, run_id = _wait_then_restart(None)
    assert s2.notify_event("approval", "anything") == 1
    drain(s2)
    assert seen == ["ship"]


def test_a_run_saved_before_the_field_existed_still_rehydrates():
    # A stored run from 0.2.0 has no correlation ID: it rehydrates as before.
    from nodus_flow import FlowRun
    run = FlowRun(flow_name="w", user_id="u", status=FlowStatus.WAITING,
                  current_node="s", waiting_for="approval")
    store = InMemoryRunStore()
    store.save(run)
    assert FlowRehydrator(store, SchedulerEngine(), lambda r: None).rehydrate() == 1
