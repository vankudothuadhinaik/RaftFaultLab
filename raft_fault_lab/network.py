"""Seeded message scheduling and deterministic network fault controls."""

from __future__ import annotations

import random
from dataclasses import dataclass

from raft_fault_lab.model import Message


@dataclass(frozen=True, slots=True)
class Envelope:
    deliver_at: int
    sequence: int
    source: str
    target: str
    message: Message


class SimulatedNetwork:
    def __init__(self, *, seed: int, min_delay: int = 1, max_delay: int = 2) -> None:
        if min_delay < 1 or max_delay < min_delay:
            raise ValueError("network delays must satisfy 1 <= min_delay <= max_delay")
        self._random = random.Random(seed)
        self.min_delay = min_delay
        self.max_delay = max_delay
        self._sequence = 0
        self._pending: list[Envelope] = []
        self._groups: dict[str, int] = {}
        self._drop_rules: list[tuple[str | None, str | None, int]] = []
        self.sent = 0
        self.delivered = 0
        self.dropped = 0

    def register(self, node_ids: list[str]) -> None:
        self._groups = {node_id: 0 for node_id in node_ids}

    def partition(self, groups: list[list[str]]) -> None:
        """Allow delivery only within each supplied partition component."""
        flattened = [node_id for group in groups for node_id in group]
        if sorted(flattened) != sorted(self._groups):
            raise ValueError("partition must contain every node exactly once")
        if any(not group for group in groups):
            raise ValueError("partition groups cannot be empty")
        self._groups = {
            node_id: group_index for group_index, group in enumerate(groups) for node_id in group
        }

    def heal(self) -> None:
        self._groups = {node_id: 0 for node_id in self._groups}

    def drop_next(
        self, count: int = 1, *, source: str | None = None, target: str | None = None
    ) -> None:
        if count < 1:
            raise ValueError("drop count must be positive")
        self._drop_rules.append((source, target, count))

    def send(self, now: int, source: str, target: str, message: Message) -> None:
        self.sent += 1
        if self._groups[source] != self._groups[target]:
            self.dropped += 1
            return
        for index, (rule_source, rule_target, remaining) in enumerate(self._drop_rules):
            source_matches = rule_source is None or rule_source == source
            target_matches = rule_target is None or rule_target == target
            if source_matches and target_matches:
                self.dropped += 1
                if remaining == 1:
                    self._drop_rules.pop(index)
                else:
                    self._drop_rules[index] = (rule_source, rule_target, remaining - 1)
                return
        self._sequence += 1
        delay = self._random.randint(self.min_delay, self.max_delay)
        self._pending.append(Envelope(now + delay, self._sequence, source, target, message))

    def receive_due(self, now: int) -> list[Envelope]:
        due = [envelope for envelope in self._pending if envelope.deliver_at <= now]
        self._pending = [envelope for envelope in self._pending if envelope.deliver_at > now]
        due.sort(key=lambda envelope: (envelope.deliver_at, envelope.sequence))
        available: list[Envelope] = []
        for envelope in due:
            if self._groups[envelope.source] == self._groups[envelope.target]:
                available.append(envelope)
                self.delivered += 1
            else:
                self.dropped += 1
        return available

    @property
    def pending_count(self) -> int:
        return len(self._pending)
