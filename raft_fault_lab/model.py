"""Protocol data structures used by the deterministic Raft simulator."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class Role(StrEnum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"
    STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class LogEntry:
    term: int
    key: str | None = None
    value: str | None = None

    @property
    def is_noop(self) -> bool:
        return self.key is None


@dataclass(frozen=True, slots=True)
class RequestVote:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True, slots=True)
class VoteResponse:
    term: int
    granted: bool


@dataclass(frozen=True, slots=True)
class AppendEntries:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...]
    leader_commit: int


@dataclass(frozen=True, slots=True)
class AppendResponse:
    term: int
    success: bool
    match_index: int


Message = RequestVote | VoteResponse | AppendEntries | AppendResponse
