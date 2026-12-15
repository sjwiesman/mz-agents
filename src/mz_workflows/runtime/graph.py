"""Explicit input to final result validation."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Work:
    owner: str
    workflow: str
    key: str
    seq: int
    action: str
    fn: str | None
    args: str | None
    eid: str | None
    read_at: str
