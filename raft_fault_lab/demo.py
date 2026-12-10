"""A repeatable failover scenario used by the CLI and README."""

from __future__ import annotations

from dataclasses import dataclass

from raft_fault_lab.cluster import Cluster, ClusterConfig
from raft_fault_lab.model import Role


@dataclass(frozen=True, slots=True)
class DemoResult:
    initial_leader: str
    failover_leader: str
    term_after_failover: int
    ticks: int
    messages_sent: int
    messages_dropped: int
    committed_replicas: int
    node_count: int


def run_failover_demo(*, nodes: int = 5, seed: int = 42) -> tuple[Cluster, DemoResult]:
    if nodes < 3 or nodes % 2 == 0:
        raise ValueError("the failover demo requires an odd cluster of at least three nodes")
    cluster = Cluster(ClusterConfig(node_count=nodes, seed=seed))
    cluster.tick(40)
    initial = cluster.leader()
    if initial is None:
        raise RuntimeError("cluster did not elect an initial leader within 40 ticks")

    majority = [node_id for node_id in cluster.node_ids if node_id != initial.node_id]
    cluster.partition([initial.node_id], majority)
    cluster.tick(40)
    failover = cluster.leader(node_ids=set(majority))
    if failover is None:
        raise RuntimeError("majority partition did not elect a leader within 40 ticks")
    if failover.current_term <= initial.current_term:
        raise AssertionError("failover leader must have a newer term than the isolated leader")

    entry_index = cluster.put(failover.node_id, "region", "west")
    cluster.tick(12)
    if failover.commit_index < entry_index:
        raise RuntimeError("majority failed to commit the demo write")

    cluster.heal()
    cluster.tick(50)
    cluster.assert_invariants()
    if any(node.values.get("region") != "west" for node in cluster.nodes.values()):
        raise AssertionError("committed value did not converge to every node")
    if any(node.role == Role.LEADER for node in cluster.nodes.values() if not node.alive):
        raise AssertionError("stopped node cannot remain a leader")

    result = DemoResult(
        initial_leader=initial.node_id,
        failover_leader=failover.node_id,
        term_after_failover=failover.current_term,
        ticks=cluster.tick_count,
        messages_sent=cluster.network.sent,
        messages_dropped=cluster.network.dropped,
        committed_replicas=sum(
            node.values.get("region") == "west" for node in cluster.nodes.values()
        ),
        node_count=nodes,
    )
    return cluster, result
