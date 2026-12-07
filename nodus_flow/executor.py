"""FlowExecutor — run a FlowRun through its nodes."""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from collections.abc import Mapping
from typing import Any, Callable, Optional

from .definition import FlowDefinition, NodeHandler
from .run import FlowRun, FlowRunStore, FlowStatus, InMemoryRunStore
from .rehydrator import register_wait
from .scheduler import SchedulerEngine
from .signals import WorkflowWaitSignal

logger = logging.getLogger(__name__)


class FlowExecutor:
    """Execute ``FlowRun`` objects through a ``FlowDefinition``.

    Args:
        scheduler:       The scheduler to re-enqueue runs and register WAITs.
        run_store:       Persistence for FlowRun state.
        handler_registry: Mapping from ``node.handler_id`` → ``NodeHandler``.
    """

    def __init__(
        self,
        scheduler: SchedulerEngine,
        *,
        run_store: Optional[FlowRunStore] = None,
        handler_registry: Optional[dict[str, NodeHandler]] = None,
    ) -> None:
        self._scheduler = scheduler
        self._run_store = run_store if run_store is not None else InMemoryRunStore()
        self._handlers: dict[str, NodeHandler] = dict(handler_registry or {})

    def register_handler(self, handler_id: str, handler: NodeHandler) -> None:
        self._handlers[handler_id] = handler

    def start(
        self,
        definition: FlowDefinition,
        initial_state: dict[str, Any],
        user_id: str,
        *,
        trace_id: Optional[str] = None,
        priority: str = "normal",
    ) -> str:
        """Create a FlowRun and schedule it for execution.

        Returns the new run ID.
        """
        run = FlowRun(
            flow_name=definition.name,
            user_id=user_id,
            state=dict(initial_state),
            current_node=definition.start_node_id,
            trace_id=trace_id,
        )
        run.transition(FlowStatus.RUNNING)
        self._run_store.save(run)
        self._scheduler.schedule(
            run.id,
            lambda r=run, d=definition: self._execute_run(r, d),
            priority=priority,
        )
        return run.id

    def resume(
        self,
        run_id: str,
        definition: FlowDefinition,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> None:
        """Re-enqueue a waiting run after its event fires.

        *payload*, the event's data, is merged into the run's state before the
        next node runs (#8).
        """
        run = self._run_store.get(run_id)
        if run is None:
            logger.warning("[FlowExecutor] resume: run_id=%s not found", run_id)
            return
        if run.status != FlowStatus.WAITING:
            logger.debug("[FlowExecutor] resume: run_id=%s not in WAITING (status=%s)", run_id, run.status)
            return
        if payload:
            run.state.update(payload)
        run.waiting_for = None
        run.waiting_correlation_id = None
        run.transition(FlowStatus.EXECUTING)
        self._run_store.save(run)
        self._scheduler.schedule(
            run.id,
            lambda r=run, d=definition: self._execute_run(r, d),
        )

    def _execute_run(self, run: FlowRun, definition: FlowDefinition) -> None:
        """Synchronous entry point called by the scheduler.

        Call from synchronous code, or offload the callback from a running
        event loop with ``asyncio.to_thread``.
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass  # No running loop in this thread.
        else:
            run.error = (
                "Cannot execute a scheduled flow callback inside a running "
                "event loop; call it from synchronous code or use asyncio.to_thread."
            )
            run.transition(FlowStatus.FAILED)
            self._run_store.save(run)
            raise RuntimeError(run.error)

        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(self._execute_run_async(run, definition))
        except Exception as exc:
            logger.error("[FlowExecutor] execution error for run=%s: %s", run.id, exc)
        finally:
            loop.close()

    def _next_node(
        self, run: FlowRun, definition: FlowDefinition, node_id: str
    ) -> tuple[bool, Optional[str]]:
        """The successor of *node_id*, for both the normal and the WAIT path.

        Returns ``(True, next_id_or_None)``, or ``(False, None)`` after failing
        and saving *run* when more than one edge is enabled: a run follows one
        path, and through 0.2.0 the extra branches were silently dropped (#4).
        """
        try:
            return True, definition.next_node(node_id, run.state)
        except ValueError as exc:
            run.error = str(exc)
            logger.warning("[FlowExecutor] run=%s: %s", run.id, exc)
            run.transition(FlowStatus.FAILED)
            self._run_store.save(run)
            return False, None

    def _fail_flow_timeout(self, run: FlowRun, definition: FlowDefinition, node_id: str) -> None:
        run.error = (
            f"flow {definition.name!r} exceeded its timeout of "
            f"{definition.timeout_seconds}s (at node {node_id!r})"
        )
        logger.warning("[FlowExecutor] run=%s: %s", run.id, run.error)
        run.transition(FlowStatus.FAILED)
        self._run_store.save(run)

    async def _execute_run_async(self, run: FlowRun, definition: FlowDefinition) -> None:
        node_id = run.current_node
        if node_id is None:
            run.transition(FlowStatus.COMPLETED)
            self._run_store.save(run)
            return

        node = definition.get_node(node_id)
        if node is None:
            run.error = f"Node {node_id!r} not found in definition"
            run.transition(FlowStatus.FAILED)
            self._run_store.save(run)
            return

        handler = self._handlers.get(node.handler_id)
        if handler is None:
            run.error = f"No handler registered for handler_id={node.handler_id!r}"
            run.transition(FlowStatus.FAILED)
            self._run_store.save(run)
            return

        # The flow's wall-clock budget, from run.created_at, including time spent
        # waiting for an event. Through 0.2.0 neither timeout was read (#6).
        remaining: Optional[float] = None
        if definition.timeout_seconds is not None:
            elapsed = (datetime.now(timezone.utc) - run.created_at).total_seconds()
            remaining = definition.timeout_seconds - elapsed
            if remaining <= 0:
                self._fail_flow_timeout(run, definition, node_id)
                return

        run.transition(FlowStatus.EXECUTING)
        self._run_store.save(run)

        context = {
            "run_id": run.id,
            "flow_name": run.flow_name,
            "user_id": run.user_id,
            "trace_id": run.trace_id,
            "node_id": node_id,
            "node_config": node.config,
            **run.state,
        }

        # Only the handler call is retried. Through 0.2.0 the state merge was in
        # this try too, so a handler returning None raised TypeError there and
        # was re-run as if it had failed, repeating its side effects (#9).
        # A node gets the smaller of its own timeout and what is left of the
        # flow's. Running out of the node's goes through the retry path;
        # running out of the flow's fails the run, since a retry can't succeed.
        node_limit = node.timeout_seconds
        limit = node_limit
        flow_bound = False
        if remaining is not None and (limit is None or remaining < limit):
            limit, flow_bound = remaining, True
        try:
            if limit is None:
                result = await handler.execute(context)
            else:
                try:
                    result = await asyncio.wait_for(handler.execute(context), limit)
                except asyncio.TimeoutError:
                    if flow_bound:
                        self._fail_flow_timeout(run, definition, node_id)
                        return
                    raise TimeoutError(
                        f"node {node_id!r} timed out after {node_limit}s"
                    ) from None
        except WorkflowWaitSignal as wait:
            # Advance past the waiting node so resume starts from the next one
            ok, next_node = self._next_node(run, definition, node_id)
            if not ok:
                return
            run.current_node = next_node
            run.waiting_for = wait.event_type
            run.waiting_correlation_id = wait.correlation_id
            run.transition(FlowStatus.WAITING)
            self._run_store.save(run)
            register_wait(
                self._scheduler, run,
                lambda payload=None: self.resume(run.id, definition, payload),
            )
            return
        except Exception as exc:
            logger.warning("[FlowExecutor] node=%s failed: %s", node_id, exc)
            # Simple retry logic: re-enqueue up to max_retries
            retries = run.state.get("_retry_count", 0)
            max_r = node.max_retries if node.max_retries is not None else definition.max_retries
            if retries < max_r:
                run.state["_retry_count"] = retries + 1
                run.transition(FlowStatus.RUNNING)
                self._run_store.save(run)
                self._scheduler.schedule(
                    run.id,
                    lambda r=run, d=definition: self._execute_run(r, d),
                )
            else:
                run.error = str(exc)
                run.transition(FlowStatus.FAILED)
                self._run_store.save(run)
            return

        # The handler succeeded. None means "no state change"; a mapping is
        # merged; anything else breaks the NodeHandler contract and fails the
        # node once, without a retry: re-running wouldn't change the type.
        if result is None:
            pass
        elif isinstance(result, Mapping):
            run.state.update(result)
        else:
            run.error = (
                f"Handler {node.handler_id!r} for node {node_id!r} returned "
                f"{type(result).__name__}; execute() must return a dict or None"
            )
            logger.warning("[FlowExecutor] %s", run.error)
            run.transition(FlowStatus.FAILED)
            self._run_store.save(run)
            return

        # Advance to next node
        run.state.pop("_retry_count", None)
        ok, next_node = self._next_node(run, definition, node_id)
        if not ok:
            return
        if next_node is not None:
            run.current_node = next_node
            run.transition(FlowStatus.RUNNING)
            self._run_store.save(run)
            self._scheduler.schedule(
                run.id,
                lambda r=run, d=definition: self._execute_run(r, d),
            )
        else:
            run.transition(FlowStatus.COMPLETED)
            self._run_store.save(run)
