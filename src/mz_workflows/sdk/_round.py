"""A record of what one run of a workflow read and wrote.

A body runs from the top on every attempt. Every key it reads is looked up in the snapshot the runtime
sent with the invocation, and recorded as a read of the scope (step or iteration) the body is in at
the time. Everything it declares is collected here too, and `invoke` sends all of it back as the
run's emission. `Ctx` is the public face of a Round. `_pending` and `_loops` read and write it.
"""

from __future__ import annotations

from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from mz_workflows.protocol.keys import deadline_key, race_key, sealed_key
from mz_workflows.protocol.models import Approval, Call, Child, Effect, InvokeRequest, LogEntry, Read, ScopeDone
from mz_workflows.sdk._scopes import common_scope
from mz_workflows.sdk.errors import NeedKeys, Suspend, Unhold
from mz_workflows.sdk.timescale import ms, ms_of

if TYPE_CHECKING:
    from mz_workflows.sdk._pending import Pending

# A key the snapshot knows has no value: a row that does not exist, a call not yet answered.
ABSENT = object()
# What Round.await_key returns when the awaited key's timeout passed first.
TIMED_OUT = object()


class Round:
    """A record of one run of a workflow.

    The snapshot one round reads from, and what the body read and declared in it so far."""

    def __init__(self, request: InvokeRequest, workflow: str) -> None:
        self.workflow = workflow
        self.case_id = request.case_id
        # The snapshot. A key in neither `_values` nor `_absent` is unknown: reading it ends the
        # attempt with NeedKeys, and the worker runs the body again with the key.
        self.read_at = request.read_at
        self._values = request.snapshot.values
        self._absent = set(request.snapshot.absent)
        self._timers = request.timers  # When each timer and race reached before fires, as far as known.
        # The values the run before this one peeked, by (key, scope), where they hold: a peek there returns them.
        self._held = {(h.key, h.scope): (ABSENT if h.absent else h.value) for h in request.held}
        self._held_used: dict[str, Any] = {}  # Keys a peek answered from `_held`, with the value it returned.

        # The emission.
        self.reads: dict[str, Read] = {}
        self.peeks: dict[tuple[str, str | None], Read] = {}  # Keys only peeked, by (key, scope): no premise.
        self.calls: dict[str, Call] = {}
        self.approvals: dict[tuple[str | None, str], Approval] = {}  # By (scope, name).
        self.effects: dict[str, Effect] = {}
        self.children: dict[tuple[str, str], Child] = {}  # By (workflow, case_id).
        self.logs: list[LogEntry] = []
        self.scopes_done: dict[str, ScopeDone] = {}

        # Checks on the body.
        self.pending: list[Pending[Any]] = []  # Every Pending created, to find those never awaited.
        self.loops: set[tuple[str, str]] = set()  # The (kind, name) of every ctx.each and ctx.loop reached.
        self.firsts: set[str] = set()  # The scope of every ctx.first run.
        self.input_json: Any = None  # The body's input, which seeds its loops.

        # The step or iteration the body is in, as a scope path, and the ones it is nested in.
        self.scope: str | None = None
        self.deferred: list[str] = []  # Keys needed but not yet known, see `defer`.
        # How many times an automatic undo voided the step or iteration the body is in, or one it runs
        # under. Effects it declares may take up to this many issues past their compensated ones.
        self.generation = 0
        self._stack: list[tuple[str | None, int]] = []

    # Reads.

    def defer(self, key: str) -> None:
        """Notes a key the body needs but can go on without for now. An attempt that ends with deferred keys
        is a miss of them, together with any key it stopped on, so one fetch learns them all."""
        self.deferred.append(key)

    def knows(self, key: str) -> bool:
        """Whether the snapshot has `key`, as a value or as absent."""
        return key in self._values or key in self._absent

    def peek(self, key: str) -> Any:
        """The value of `key` (or ABSENT), without recording a read, for a caller that decides which
        scope the read belongs to before it records it with `get`. Raises NeedKeys if it is unknown."""
        if not self.knows(key):
            raise NeedKeys([key])
        return self._values.get(key, ABSENT)

    def get(self, key: str, *, fire_at: int | None = None, ref: str | None = None, scope: Any = ABSENT) -> Any:
        """The value of `key` (or ABSENT), recorded as a read of `scope`, by default the scope the body
        is in. `fire_at` and `ref` describe a timer or race key to the runtime. Raises NeedKeys if the
        snapshot does not know it."""
        val = self.peek(key)
        self._note(key, fire_at, ref, self.scope if scope is ABSENT else scope)
        return val

    def look(self, keys: Sequence[str]) -> list[Any]:
        """The values of `keys` (or ABSENT), each recorded as a peek of the scope the body is in: a read
        that is no premise of the run, unless the run also reads it. A peek in a scope where the run
        before this one peeked the key, and that peek holds, returns the value that run saw
        (`InvokeRequest.held`). Raises NeedKeys naming every other key the snapshot does not know."""
        held = {k: self._held[(k, self.scope)] for k in keys if k not in self.reads and (k, self.scope) in self._held}
        unknown = [k for k in keys if k not in held and not self.knows(k)]
        if unknown:
            raise NeedKeys(unknown)
        vals = []
        for k in keys:
            if k in held:
                vals.append(held[k])
                self._held_used[k] = held[k]
            else:
                vals.append(self._values.get(k, ABSENT))
            if k not in self.reads:
                self.peeks.setdefault((k, self.scope), Read(key=k, scope=self.scope, premise=False))
        return vals

    def all_reads(self) -> list[Read]:
        """The reads to report: every premise, then every key only peeked, once per scope it was peeked in."""
        return [*self.reads.values(), *(r for (k, _), r in self.peeks.items() if k not in self.reads)]

    def probe(self, keys: Sequence[str]) -> list[Any]:
        """The values of `keys` (or ABSENT), recording each read. Raises NeedKeys naming every key the
        snapshot does not know, so one fetch learns them all."""
        unknown = [k for k in keys if not self.knows(k)]
        if unknown:
            raise NeedKeys(unknown)
        return [self.get(k) for k in keys]

    def _note(self, key: str, fire_at: int | None, ref: str | None, scope: str | None) -> None:
        """Records a read of `key` in `scope`. A key read in several scopes is recorded in the innermost
        scope that contains them all."""
        prior = self.reads.get(key)
        if prior is None:
            if key in self._held_used and self._held_used[key] != self._values.get(key, ABSENT):
                raise Unhold(key)  # The body used a held value the premise now contradicts.
            for peeked in [p for p in self.peeks if p[0] == key]:  # A key read and peeked is a premise.
                scope = common_scope(self.peeks.pop(peeked).scope, scope)
            self.reads[key] = Read(key=key, fire_at=fire_at, ref=ref, scope=scope)
        elif prior.scope != scope and (common := common_scope(prior.scope, scope)) != prior.scope:
            self.reads[key] = prior.model_copy(update={"scope": common})

    # Timers and timeouts.

    def fire_at(self, key: str, after: timedelta) -> int:
        """When the timer or race `key` fires: `after` past the first round that reached it. The runtime
        sends the deadline it recorded then, so a re-run does not push it back: with the invocation when
        the previous run read the key, else when the worker fetches its internal `deadline_key`. Raises
        NeedKeys for that key while neither has said whether one was recorded, naming `key` too when the
        snapshot does not know it, since every caller reads `key` next: one fetch answers both."""
        if key in self._timers:
            return self._timers[key]
        if deadline_key(key) in self._absent:
            return self.read_at + ms(after)
        raise NeedKeys([deadline_key(key)] if self.knows(key) else [deadline_key(key), key])

    def timer_fired(self, key: str, *, after: timedelta | None = None, at: datetime | None = None) -> bool:
        """Whether the timer `key` fired, reading it. It fires at the aware datetime `at`, which moves
        with the data it is computed from, or `after` past the first round that reached it."""
        if at is not None:
            fire_at = ms_of(at)
        else:
            assert after is not None
            fire_at = self.fire_at(key, after)
        return self.get(key, fire_at=fire_at) is not ABSENT

    def await_key(self, key: str, *, timeout: timedelta | None, race: str) -> Any:
        """The value of `key`, or TIMED_OUT once `timeout` passes first. Raises Suspend while it has
        neither.

        With a timeout, the body reads the race `race` in place of `key`: the runtime resolves it to
        `key`'s value, or to a timeout once the deadline passes, whichever comes first, and keeps that.
        So an answer that arrives after the deadline is ignored."""
        if timeout is None:
            awaited = key
            val = self.get(key)
        else:
            awaited = race_key(self.workflow, self.case_id, race)
            val = self.get(awaited, fire_at=self.fire_at(awaited, timeout), ref=key)
            if isinstance(val, dict) and val.get("timed_out"):
                return TIMED_OUT
        if val is ABSENT:
            raise Suspend([awaited])
        return val

    # Scopes.

    def scoped(self, name: str) -> str:
        """`name` inside the scope the body is in: a nested step's scope, or a timer, race or approval
        name, qualified so that steps and iterations never share one."""
        return name if self.scope is None else f"{self.scope}/{name}"

    def enter(self, scope: str, generation: int) -> None:
        """Runs what follows in `scope`, a step or iteration reached at `generation`, until `leave`."""
        self._stack.append((self.scope, self.generation))
        self.scope = scope
        self.generation += generation

    def leave(self) -> None:
        self.scope, self.generation = self._stack.pop()

    @contextmanager
    def in_scope(self, scope: str, generation: int) -> Generator[None]:
        """Runs the block in `scope`, a step reached at `generation`."""
        self.enter(scope, generation)
        try:
            yield
        finally:
            self.leave()

    def live_seal(self, scope_of: Callable[[int], str]) -> tuple[str, int, Any]:
        """The newest generation of a step or `ctx.first`: the scope `scope_of(generation)` for the first
        generation whose seal an automatic undo has not voided, that generation, and its seal (or ABSENT
        while it is not sealed). Each seal read is a read of its own scope."""
        generation = 0
        while True:
            scope = scope_of(generation)
            seal = self.get(sealed_key(self.workflow, self.case_id, scope), scope=scope)
            if seal is ABSENT or seal.get("status") != "voided":
                return scope, generation, seal
            generation += 1

    @staticmethod
    def tagged(prior: Any, scope: str | None) -> Any:
        """`prior`, a recorded effect or child, moved to the innermost scope that contains its scope and
        `scope`."""
        common = common_scope(prior.scope, scope)
        return prior if common == prior.scope else prior.model_copy(update={"scope": common})

    def unawaited(self) -> list[Pending[Any]]:
        return [p for p in self.pending if p._must_await and not p._awaited]
