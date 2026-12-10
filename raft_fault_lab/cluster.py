"""Discrete-event cluster implementing the core Raft election and log rules."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from raft_fault_lab.model import (
    AppendEntries,
    AppendResponse,
    LogEntry,
    Message,
    RequestVote,
    Role,
    VoteResponse,
)
from raft_fault_lab.network import SimulatedNetwork


@dataclass(frozen=True, slots=True)
class ClusterConfig:
    node_count: int = 5
    seed: int = 42
    election_timeout_min: int = 7
    election_timeout_max: int = 13
    heartbeat_interval: int = 2
    network_delay_min: int = 1
    network_delay_max: int = 2

    def __post_init__(self) -> None:
        if self.node_count < 1:
            raise ValueError("node_count must be at least 1")
        if self.election_timeout_min <= self.heartbeat_interval:
            raise ValueError("minimum election timeout must exceed heartbeat interval")
        if self.election_timeout_max < self.election_timeout_min:
            raise ValueError("election timeout range is invalid")
        if self.heartbeat_interval < 1:
            raise ValueError("heartbeat interval must be positive")


@dataclass(slots=True)
class Node:
    node_id: str
    role: Role = Role.FOLLOWER
    current_term: int = 0
    voted_for: str | None = None
    log: list[LogEntry] = field(default_factory=list)
    commit_index: int = 0
    last_applied: int = 0
    values: dict[str, str] = field(default_factory=dict)
    votes_received: set[str] = field(default_factory=set)
    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)
    election_elapsed: int = 0
    election_timeout: int = 0
    last_heartbeat: int = 0
    alive: bool = True

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0


class Cluster:
    """A seeded Raft cluster with virtual time and inspectable fault controls."""

    def __init__(self, config: ClusterConfig | None = None) -> None:
        self.config = config or ClusterConfig()
        self.tick_count = 0
        self._random = random.Random(self.config.seed)
        self.node_ids = [f"n{index + 1}" for index in range(self.config.node_count)]
        self.nodes = {node_id: Node(node_id) for node_id in self.node_ids}
        self.network = SimulatedNetwork(
            seed=self.config.seed ^ 0x5A17,
            min_delay=self.config.network_delay_min,
            max_delay=self.config.network_delay_max,
        )
        self.network.register(self.node_ids)
        self.events: list[dict[str, Any]] = []
        self._last_commit_indices = {node_id: 0 for node_id in self.node_ids}
        for node in self.nodes.values():
            self._reset_election_timer(node)

    @property
    def quorum(self) -> int:
        return len(self.nodes) // 2 + 1

    def tick(self, count: int = 1) -> None:
        if count < 1:
            raise ValueError("tick count must be positive")
        for _ in range(count):
            self.tick_count += 1
            self._deliver_due()
            for node in self.nodes.values():
                if not node.alive:
                    continue
                if node.role == Role.LEADER:
                    if self.tick_count - node.last_heartbeat >= self.config.heartbeat_interval:
                        self._broadcast_append(node)
                        node.last_heartbeat = self.tick_count
                else:
                    node.election_elapsed += 1
                    if node.election_elapsed >= node.election_timeout:
                        self._start_election(node)
            self._deliver_due()
            self._assert_commit_monotonicity()

    def run(self, ticks: int) -> None:
        if ticks < 0:
            raise ValueError("ticks cannot be negative")
        if ticks:
            self.tick(ticks)

    def leaders(self) -> list[Node]:
        return [node for node in self.nodes.values() if node.alive and node.role == Role.LEADER]

    def leader(self, *, term: int | None = None, node_ids: set[str] | None = None) -> Node | None:
        candidates = [
            node
            for node in self.leaders()
            if (term is None or node.current_term == term)
            and (node_ids is None or node.node_id in node_ids)
        ]
        return max(candidates, key=lambda node: node.current_term, default=None)

    def put(self, leader_id: str, key: str, value: str) -> int:
        if not key:
            raise ValueError("key cannot be empty")
        leader = self.nodes[leader_id]
        if not leader.alive or leader.role != Role.LEADER:
            raise ValueError(f"{leader_id} is not an active leader")
        leader.log.append(LogEntry(leader.current_term, key, value))
        index = len(leader.log)
        leader.match_index[leader_id] = index
        self._record("client_append", node=leader_id, index=index, key=key, value=value)
        self._broadcast_append(leader)
        self._advance_commit(leader)
        return index

    def crash(self, node_id: str) -> None:
        node = self.nodes[node_id]
        if not node.alive:
            return
        node.alive = False
        node.role = Role.STOPPED
        self._record("crash", node=node_id, term=node.current_term)

    def restart(self, node_id: str) -> None:
        node = self.nodes[node_id]
        if node.alive:
            return
        node.alive = True
        node.role = Role.FOLLOWER
        node.votes_received.clear()
        node.election_elapsed = 0
        self._reset_election_timer(node)
        self._record("restart", node=node_id, term=node.current_term)

    def partition(self, *groups: list[str]) -> None:
        self.network.partition([list(group) for group in groups])
        self._record("partition", groups=[list(group) for group in groups])

    def heal(self) -> None:
        self.network.heal()
        self._record("heal")

    def drop_next_message(
        self, count: int = 1, *, source: str | None = None, target: str | None = None
    ) -> None:
        self.network.drop_next(count, source=source, target=target)
        self._record("drop_rule", count=count, source=source, target=target)

    def check_invariants(self) -> list[str]:
        violations: list[str] = []
        leaders_by_term: dict[int, list[str]] = {}
        for node in self.nodes.values():
            if node.alive and node.role == Role.LEADER:
                leaders_by_term.setdefault(node.current_term, []).append(node.node_id)
            if node.commit_index > len(node.log):
                violations.append(f"{node.node_id}: commit index exceeds its log")
            if node.last_applied > node.commit_index:
                violations.append(f"{node.node_id}: applied beyond the commit index")
        for term, leader_ids in leaders_by_term.items():
            if len(leader_ids) > 1:
                violations.append(f"term {term}: multiple leaders {sorted(leader_ids)}")

        alive_nodes = [node for node in self.nodes.values() if node.alive]
        for left_index, left in enumerate(alive_nodes):
            for right in alive_nodes[left_index + 1 :]:
                shared = min(left.commit_index, right.commit_index)
                for index in range(shared):
                    if left.log[index] != right.log[index]:
                        violations.append(
                            f"committed prefix mismatch: {left.node_id} vs {right.node_id} "
                            f"at index {index + 1}"
                        )
                        break
                common_length = min(len(left.log), len(right.log))
                for index in range(common_length):
                    if (
                        left.log[index].term == right.log[index].term
                        and left.log[index] != right.log[index]
                    ):
                        violations.append(
                            f"log matching violation: {left.node_id} vs {right.node_id} "
                            f"at index {index + 1}"
                        )
                        break
        return violations

    def assert_invariants(self) -> None:
        violations = self.check_invariants()
        if violations:
            raise AssertionError("\n".join(violations))

    def export_jsonl(self) -> str:
        import json

        return "".join(json.dumps(event, sort_keys=True) + "\n" for event in self.events)

    def _deliver_due(self) -> None:
        for envelope in self.network.receive_due(self.tick_count):
            target = self.nodes[envelope.target]
            if target.alive:
                self._record(
                    "message_delivered",
                    source=envelope.source,
                    target=envelope.target,
                    message=type(envelope.message).__name__,
                )
                self._handle(target, envelope.source, envelope.message)
            else:
                self._record(
                    "message_discarded",
                    source=envelope.source,
                    target=envelope.target,
                    reason="target_down",
                )

    def _handle(self, node: Node, source: str, message: Message) -> None:
        if isinstance(message, RequestVote):
            self._handle_request_vote(node, source, message)
        elif isinstance(message, VoteResponse):
            self._handle_vote_response(node, source, message)
        elif isinstance(message, AppendEntries):
            self._handle_append_entries(node, source, message)
        elif isinstance(message, AppendResponse):
            self._handle_append_response(node, source, message)
        else:
            raise TypeError(f"unsupported message type: {type(message)!r}")

    def _handle_request_vote(self, node: Node, source: str, request: RequestVote) -> None:
        if request.term < node.current_term:
            self._send(node.node_id, source, VoteResponse(node.current_term, False))
            return
        if request.term > node.current_term:
            self._become_follower(node, request.term)
        log_is_current = (request.last_log_term, request.last_log_index) >= (
            node.last_log_term,
            node.last_log_index,
        )
        granted = log_is_current and node.voted_for in (None, request.candidate_id)
        if granted:
            node.voted_for = request.candidate_id
            self._reset_election_timer(node)
        self._send(node.node_id, source, VoteResponse(node.current_term, granted))
        self._record("vote", node=node.node_id, candidate=request.candidate_id, granted=granted)

    def _handle_vote_response(self, node: Node, source: str, response: VoteResponse) -> None:
        if response.term > node.current_term:
            self._become_follower(node, response.term)
            return
        if (
            node.role != Role.CANDIDATE
            or response.term != node.current_term
            or not response.granted
        ):
            return
        node.votes_received.add(source)
        if len(node.votes_received) >= self.quorum:
            self._become_leader(node)

    def _handle_append_entries(self, node: Node, source: str, request: AppendEntries) -> None:
        if request.term < node.current_term:
            self._send(
                node.node_id, source, AppendResponse(node.current_term, False, len(node.log))
            )
            return
        if request.term > node.current_term or node.role != Role.FOLLOWER:
            self._become_follower(node, request.term)
        else:
            node.current_term = request.term
        self._reset_election_timer(node)
        if request.prev_log_index > len(node.log):
            self._send(
                node.node_id, source, AppendResponse(node.current_term, False, len(node.log))
            )
            return
        if (
            request.prev_log_index
            and node.log[request.prev_log_index - 1].term != request.prev_log_term
        ):
            conflict_term = node.log[request.prev_log_index - 1].term
            while node.log and node.log[-1].term >= conflict_term:
                if len(node.log) <= node.commit_index:
                    break
                node.log.pop()
            self._send(
                node.node_id, source, AppendResponse(node.current_term, False, len(node.log))
            )
            return

        for offset, entry in enumerate(request.entries):
            index = request.prev_log_index + offset + 1
            if index <= len(node.log):
                if node.log[index - 1] == entry:
                    continue
                if index <= node.commit_index:
                    self._record("reject_committed_conflict", node=node.node_id, index=index)
                    self._send(
                        node.node_id,
                        source,
                        AppendResponse(node.current_term, False, len(node.log)),
                    )
                    return
                del node.log[index - 1 :]
            node.log.append(entry)
        if request.leader_commit > node.commit_index:
            node.commit_index = min(request.leader_commit, len(node.log))
            self._apply_committed(node)
        match_index = request.prev_log_index + len(request.entries)
        self._send(node.node_id, source, AppendResponse(node.current_term, True, match_index))

    def _handle_append_response(self, node: Node, source: str, response: AppendResponse) -> None:
        if response.term > node.current_term:
            self._become_follower(node, response.term)
            return
        if node.role != Role.LEADER or response.term != node.current_term:
            return
        if response.success:
            node.match_index[source] = max(node.match_index.get(source, 0), response.match_index)
            node.next_index[source] = node.match_index[source] + 1
            self._advance_commit(node)
        else:
            node.next_index[source] = max(1, node.next_index.get(source, len(node.log) + 1) - 1)
            self._send_append_to(node, source)

    def _start_election(self, node: Node) -> None:
        node.role = Role.CANDIDATE
        node.current_term += 1
        node.voted_for = node.node_id
        node.votes_received = {node.node_id}
        self._reset_election_timer(node)
        self._record("election_started", node=node.node_id, term=node.current_term)
        if len(node.votes_received) >= self.quorum:
            self._become_leader(node)
            return
        request = RequestVote(
            node.current_term, node.node_id, node.last_log_index, node.last_log_term
        )
        for peer_id in self.node_ids:
            if peer_id != node.node_id:
                self._send(node.node_id, peer_id, request)

    def _become_leader(self, node: Node) -> None:
        node.role = Role.LEADER
        node.votes_received.clear()
        for peer_id in self.node_ids:
            node.next_index[peer_id] = len(node.log) + 1
            node.match_index[peer_id] = 0
        node.match_index[node.node_id] = len(node.log)
        node.log.append(LogEntry(node.current_term))
        node.match_index[node.node_id] = len(node.log)
        node.last_heartbeat = self.tick_count - self.config.heartbeat_interval
        self._record("leader_elected", node=node.node_id, term=node.current_term)
        self._broadcast_append(node)

    def _become_follower(self, node: Node, term: int) -> None:
        if term < node.current_term:
            return
        changed_term = term > node.current_term
        old_role = node.role
        node.current_term = term
        node.role = Role.FOLLOWER
        node.votes_received.clear()
        if changed_term:
            node.voted_for = None
        self._reset_election_timer(node)
        if old_role != Role.FOLLOWER or changed_term:
            self._record("became_follower", node=node.node_id, term=term)

    def _broadcast_append(self, leader: Node) -> None:
        for peer_id in self.node_ids:
            if peer_id != leader.node_id:
                self._send_append_to(leader, peer_id)
        self._advance_commit(leader)

    def _send_append_to(self, leader: Node, peer_id: str) -> None:
        next_index = min(leader.next_index.get(peer_id, len(leader.log) + 1), len(leader.log) + 1)
        prev_index = next_index - 1
        request = AppendEntries(
            term=leader.current_term,
            leader_id=leader.node_id,
            prev_log_index=prev_index,
            prev_log_term=leader.log[prev_index - 1].term if prev_index else 0,
            entries=tuple(leader.log[prev_index:]),
            leader_commit=leader.commit_index,
        )
        self._send(leader.node_id, peer_id, request)

    def _advance_commit(self, leader: Node) -> None:
        for index in range(len(leader.log), leader.commit_index, -1):
            if leader.log[index - 1].term != leader.current_term:
                continue
            replicated = 1 + sum(
                1
                for peer_id in self.node_ids
                if peer_id != leader.node_id and leader.match_index.get(peer_id, 0) >= index
            )
            if replicated >= self.quorum:
                leader.commit_index = index
                self._apply_committed(leader)
                self._record("commit_advanced", node=leader.node_id, index=index)
                for peer_id in self.node_ids:
                    if peer_id != leader.node_id:
                        self._send_append_to(leader, peer_id)
                break

    def _apply_committed(self, node: Node) -> None:
        while node.last_applied < node.commit_index:
            node.last_applied += 1
            entry = node.log[node.last_applied - 1]
            if not entry.is_noop:
                assert entry.key is not None and entry.value is not None
                node.values[entry.key] = entry.value
            self._record("applied", node=node.node_id, index=node.last_applied, key=entry.key)

    def _reset_election_timer(self, node: Node) -> None:
        node.election_elapsed = 0
        node.election_timeout = self._random.randint(
            self.config.election_timeout_min, self.config.election_timeout_max
        )

    def _send(self, source: str, target: str, message: Message) -> None:
        self.network.send(self.tick_count, source, target, message)
        self._record(
            "message_sent",
            source=source,
            target=target,
            message=type(message).__name__,
            term=message.term,
        )

    def _record(self, event: str, **details: Any) -> None:
        self.events.append({"tick": self.tick_count, "event": event, **details})

    def _assert_commit_monotonicity(self) -> None:
        for node_id, node in self.nodes.items():
            previous = self._last_commit_indices[node_id]
            if node.commit_index < previous:
                raise AssertionError(f"{node_id}: commit index moved backwards")
            self._last_commit_indices[node_id] = node.commit_index
