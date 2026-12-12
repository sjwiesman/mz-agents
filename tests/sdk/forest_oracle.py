"""A reference evaluator of reactive loops over an in-memory forest, independent of the SDK and engines.

`evaluate` follows the design's reference algorithm: from position 0, take the largest clean,
unforced old block that starts at the current position with the current state as its input, otherwise
run the transition there, until a transition stops, waits or fails. A loop that waits or fails keeps the
reads of its unfinished transition as live reads of the run, and its old blocks from that position on as
passive candidates. `first_invalid` is the recheck of a recorded run: the least position whose leaf, or
whose unfinished transition, saw a value that is no longer current. Candidates never count.

A transition may run a nested loop with `Reader.loop`. Its blocks belong to the leaf of the containing
transition, and a dirty or forced nested block makes that leaf dirty or forced.

Values cross every boundary as copies: a transition cannot change a recorded state or dependency.
Dirtiness is computed here by brute force over the whole old forest, which the engines maintain
incrementally; `Outcome.visits` counts only the blocks the reuse walk itself visits.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from mz_workflows.protocol.forest import Block, Cover, Dep, append, blocks, leaf, leaves, split
from mz_workflows.protocol.framed import ABSENT, digest, same

PENDING = object()
"""A world value that is not there yet, such as an unanswered call: a transition that reads it waits."""


class Wait(Exception):
    """A transition read a pending key."""

    def __init__(self, key: str) -> None:
        super().__init__(key)
        self.key = key


@dataclass
class Continue:
    state: Any


@dataclass
class Stop:
    state: Any


@dataclass
class Saved:
    """The latest recorded evaluation of one loop: its seed, the prefix it used, old blocks kept as
    candidates, and the reads and nested loops of a transition that waited or failed."""

    seed: str = ""
    used: Cover = ()
    candidates: Cover = ()
    open: tuple[Dep, ...] = ()
    open_children: dict[str, Saved] = field(default_factory=dict)


@dataclass
class Outcome:
    status: str  # "stopped", "waiting" or "failed"
    state: Any
    saved: Saved
    ran: list[int]
    trace: list[str]
    visits: int
    waiting_on: str | None = None
    error: str | None = None


class Store:
    """State values by ID, each stored once as a private copy."""

    def __init__(self) -> None:
        self.values: dict[str, Any] = {}

    def put(self, value: Any) -> str:
        oid = digest("state", value)
        if oid in self.values:
            assert same(self.values[oid], value), f"two values with ID {oid}"
        else:
            self.values[oid] = copy.deepcopy(value)
        return oid

    def get(self, oid: str) -> Any:
        return copy.deepcopy(self.values[oid])


Transition = Callable[[int, Any, "Reader"], Continue | Stop]


class Reader:
    """What a transition may do: read a key of the world, force its own execution on every run, and run a
    nested loop."""

    def __init__(self, ev: _Evaluation, position: int, children: dict[str, Saved]) -> None:
        self.ev, self.position, self.children = ev, position, children
        self.deps: dict[str, Any] = {}
        self.forced = False
        self.nested: dict[str, Saved] = {}

    def read(self, key: str) -> Any:
        value = self.ev.world.get(key, ABSENT)
        if value is PENDING:
            raise Wait(key)
        self.deps.setdefault(key, copy.deepcopy(value))
        return copy.deepcopy(value)

    def force(self) -> None:
        self.forced = True

    def loop(self, name: str, init: Any, transition: Transition) -> Any:
        if name in self.nested:
            raise ValueError(f"nested loop {name!r} reached twice")
        seed = self.ev.child_seed(self.position, name)
        prefix = f"{self.ev.prefix}{self.position}/{name}/"
        child = _Evaluation(seed, self.ev.world, self.ev.store, prefix, self.ev.visited)
        out = child.run(init, transition, self.children.get(name, Saved()), self.ev.reuse)
        self.nested[name] = out.saved
        self.ev.trace += out.trace
        if out.status == "waiting":
            assert out.waiting_on is not None
            raise Wait(out.waiting_on)
        if out.status == "failed":
            raise RuntimeError(f"nested loop {name!r} failed: {out.error}")
        return out.state


class _Evaluation:
    def __init__(self, seed: str, world: Mapping[str, Any], store: Store, prefix: str, visited: set[str]) -> None:
        self.seed, self.world, self.store, self.prefix, self.visited = seed, world, store, prefix, visited
        self.trace: list[str] = []
        self.reuse = True

    def child_seed(self, position: int, name: str) -> str:
        return digest("seed", [self.seed, position, name])

    def run(self, init: Any, transition: Transition, saved: Saved, reuse: bool) -> Outcome:
        self.reuse = reuse
        compatible = reuse and saved.seed == self.seed
        old = tuple(sorted(saved.used + saved.candidates, key=lambda b: b.lo)) if compatible else ()
        bad = dirty_blocks(old, self.world)
        unfinished_at = sum(b.size for b in saved.used) if compatible and (saved.open or saved.open_children) else -1
        roots = iter(old)
        root: Block | None = next(roots, None)

        def clean_from(i: int, state_id: str) -> Block | None:
            """The largest clean, unforced old block that starts at `i` with input `state_id`. The roots are
            walked once: a root left behind is never visited again."""
            nonlocal root
            while root is not None and root.hi <= i:
                root = next(roots, None)
            b = root
            while b is not None and b.lo <= i < b.hi:
                self.visited.add(b.bid)
                if b.lo == i and b.input == state_id and not b.force and b.bid not in bad:
                    return b
                if b.left is None or b.right is None:
                    return None
                b = b.left if i < b.left.hi else b.right
            return None

        def old_children(i: int) -> dict[str, Saved]:
            if i == unfinished_at:
                return dict(saved.open_children)
            for b in old:
                if b.lo <= i < b.hi:
                    found = next((lf for lf in leaves((b,)) if lf.lo == i), None)
                    if found is not None:
                        return {
                            name: Saved(digest("seed", [self.seed, i, name]), cover) for name, cover in found.children
                        }
            return {}

        i, state_id, used, ran = 0, self.store.put(init), (), []
        while True:
            b = clean_from(i, state_id)
            if b is not None:
                used = append(used, b)
                i, state_id = b.hi, b.output
                if b.stop:
                    return self._outcome("stopped", state_id, Saved(self.seed, used), ran)
                continue
            reader = Reader(self, i, old_children(i))
            self.trace.append(f"{self.prefix}{i}")
            ran.append(i)
            try:
                result = transition(i, self.store.get(state_id), reader)
            except Exception as e:  # noqa: BLE001  A failed transition is an outcome of the loop.
                _, candidates = split(old, i)
                partial = Saved(self.seed, used, candidates, _deps(reader), dict(reader.nested))
                if isinstance(e, Wait):
                    return self._outcome("waiting", state_id, partial, ran, waiting_on=e.key)
                return self._outcome("failed", state_id, partial, ran, error=repr(e))
            out = self.store.put(result.state)
            stop = isinstance(result, Stop)
            children = sorted(reader.nested.items())
            made = leaf(self.seed, i, state_id, out, stop=stop, force=reader.forced, deps=_deps(reader),
                        children=[(name, s.used) for name, s in children])  # fmt: skip
            used = append(used, made)
            i, state_id = i + 1, out
            if stop:
                return self._outcome("stopped", state_id, Saved(self.seed, used), ran)

    def _outcome(self, status: str, state_id: str, saved: Saved, ran: list[int], **extra: Any) -> Outcome:
        return Outcome(status, self.store.get(state_id), saved, ran, self.trace, len(self.visited), **extra)


def _deps(reader: Reader) -> tuple[Dep, ...]:
    return tuple(Dep(k, v) for k, v in reader.deps.items())


def _stale(dep: Dep, world: Mapping[str, Any]) -> bool:
    now = world.get(dep.key, ABSENT)
    return now is PENDING or not same(now, dep.value)


def dirty_blocks(cover: Cover, world: Mapping[str, Any]) -> set[str]:
    """The IDs of every block under `cover` with a leaf whose dependency no longer holds, or whose nested
    loop has one."""
    memo: dict[str, bool] = {}

    def bad(b: Block) -> bool:
        if b.bid not in memo:
            if b.left is not None and b.right is not None:
                memo[b.bid] = bad(b.left) | bad(b.right)
            else:
                stale = any(_stale(d, world) for d in b.deps)
                memo[b.bid] = stale | any(bad(c) for _, cover in b.children for c in cover)
        return memo[b.bid]

    return {b.bid for b in blocks(cover) if bad(b)}


def first_invalid(saved: Saved, world: Mapping[str, Any]) -> int | None:
    """The least position of the recorded run `saved` that no longer holds under `world`: a used leaf, or
    the unfinished transition after them. Candidates are passive and never count."""
    bad = dirty_blocks(saved.used, world)
    found = next((b.lo for b in leaves(saved.used) if b.bid in bad), None)
    if found is not None:
        return found
    at = sum(b.size for b in saved.used)
    if any(_stale(d, world) for d in saved.open):
        return at
    if any(first_invalid(child, world) is not None for child in saved.open_children.values()):
        return at
    return None


def evaluate(
    seed: str,
    init: Any,
    transition: Transition,
    world: Mapping[str, Any],
    saved: Saved,
    store: Store,
    *,
    reuse: bool = True,
) -> Outcome:
    return _Evaluation(seed, world, store, "", set()).run(init, transition, saved, reuse)
