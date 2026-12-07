"""FlowDefinition — declarative DAG specification."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

try:
    from typing import Protocol, runtime_checkable
except ImportError:
    from typing_extensions import Protocol, runtime_checkable  # type: ignore[assignment]

from .signals import WorkflowWaitSignal


@runtime_checkable
class NodeHandler(Protocol):
    """A callable that executes one node in a flow.

    The handler receives the current flow context (state dict) and returns
    a dict that is merged into the run's state, or ``None`` for no change.
    Any other return value fails the node, once, without a retry. To suspend
    execution, raise ``WorkflowWaitSignal``. An exception is retried up to
    ``max_retries``.
    """

    async def execute(self, context: dict[str, Any]) -> Optional[dict[str, Any]]: ...


@dataclass
class FlowNode:
    """One node in a flow graph.

    Attributes
    ----------
    id:              Unique node identifier within the flow.
    handler_id:      Key used to look up the handler in a registry.
    config:          Static node configuration passed to the handler.
    max_retries:     Node-level retry override (None = use flow default).
    timeout_seconds: Seconds one call to the handler may take (None = no limit).
                     Over it, ``TimeoutError`` goes through the retry path.
    """

    id: str
    handler_id: str
    config: dict[str, Any] = field(default_factory=dict)
    max_retries: Optional[int] = None
    timeout_seconds: Optional[int] = None


@dataclass
class FlowEdge:
    """A directed edge between two flow nodes.

    Attributes
    ----------
    source_id:  Source node ID.
    target_id:  Target node ID.
    condition:  Optional condition key checked in flow state.
                Edge is followed when ``state.get(condition)`` is truthy.
    """

    source_id: str
    target_id: str
    condition: Optional[str] = None


@dataclass
class FlowDefinition:
    """Complete declarative definition of a workflow.

    Attributes
    ----------
    name:             Unique flow name (used as registry key).
    nodes:            All nodes in the DAG.
    edges:            All directed edges.
    max_retries:      Default retry count for all nodes.
    timeout_seconds:  Maximum wall-clock time for the entire run, from
                      ``run.created_at``, including time spent waiting.
                      Exceeding it fails the run, without a retry.
    initial_node_id:  Node to execute first (defaults to first in list).

    A run follows **one path**: after a node, exactly one outgoing edge may be
    enabled. So a node may have at most one unconditional outgoing edge
    (checked here, raising ``ValueError``), and if several edges are enabled
    at run time the run fails (see :meth:`next_node`). Through 0.2.0 the
    executor silently followed the first and dropped the rest (#4).
    """

    name: str
    nodes: list[FlowNode] = field(default_factory=list)
    edges: list[FlowEdge] = field(default_factory=list)
    max_retries: int = 3
    timeout_seconds: Optional[int] = None
    initial_node_id: Optional[str] = None

    def __post_init__(self) -> None:
        unconditional: dict[str, list[str]] = {}
        for edge in self.edges:
            if edge.condition is None:
                unconditional.setdefault(edge.source_id, []).append(edge.target_id)
        for source, targets in unconditional.items():
            if len(targets) > 1:
                raise ValueError(
                    f"node {source!r} has {len(targets)} unconditional outgoing edges "
                    f"({', '.join(targets)}); nodus-flow runs one path per run: give "
                    f"all but one a condition"
                )

    def get_node(self, node_id: str) -> Optional[FlowNode]:
        for n in self.nodes:
            if n.id == node_id:
                return n
        return None

    def next_nodes(self, node_id: str, state: dict[str, Any]) -> list[str]:
        """Return IDs of nodes reachable from *node_id* given current *state*."""
        result = []
        for edge in self.edges:
            if edge.source_id == node_id:
                if edge.condition is None or state.get(edge.condition):
                    result.append(edge.target_id)
        return result

    def next_node(self, node_id: str, state: dict[str, Any]) -> Optional[str]:
        """Return the one node to run after *node_id*, or None at the end.

        Raises:
            ValueError: when more than one outgoing edge is enabled. A run
                follows one path, so this is an error, not a choice.
        """
        targets = self.next_nodes(node_id, state)
        if len(targets) > 1:
            raise ValueError(
                f"node {node_id!r}: {len(targets)} outgoing edges are enabled "
                f"({', '.join(targets)}); exactly one may be"
            )
        return targets[0] if targets else None

    @property
    def start_node_id(self) -> Optional[str]:
        if self.initial_node_id:
            return self.initial_node_id
        return self.nodes[0].id if self.nodes else None
