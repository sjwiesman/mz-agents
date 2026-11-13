"""Event sequences and checkpointed iteration replay."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, TypeVar, overload

from mz_agents.protocol.identity import (
    each_chain,
    each_seed,
)
from mz_agents.protocol.keys import (
    checkpoint_key,
    escape,
    events_key,
    events_since_key,
    sealed_key,
)
from mz_agents.protocol.models import ScopeDone
from mz_agents.sdk._replay import _ABSENT, each_scope
from mz_agents.sdk.errors import (
    NeedKeys,
    StepInputChangedError,
    UsageError,
)
from mz_agents.sdk.jsonable import fields_of, from_json, to_json

if TYPE_CHECKING:
    from mz_agents.sdk.ctx import Ctx

T = TypeVar("T")
S = TypeVar("S")


@dataclass
class Iteration(Generic[T, S]):
    """One iteration of `ctx.each` or `ctx.loop`: the `item` (None in a `ctx.loop`),
    its `index`, and the `state` the previous iteration left (`init` for the
    first). Set `state` to what the next iteration should see, and in a
    `ctx.loop` call `stop()` to make this iteration the last."""

    item: T
    index: int
    state: S
    _stop: bool = field(default=False, repr=False)

    def stop(self) -> None:
        """Ends a `ctx.loop` once this iteration ends. A `ctx.each` ends when
        its items run out, and an iteration of one that calls this fails the
        run with UsageError."""
        self._stop = True


def _decode_like(example: Any, value: Any) -> Any:
    """`value` validated into the type of `example` when that is a model or
    dataclass, else as JSON."""
    tp = type(example)
    return from_json(tp, value) if fields_of(tp) is not None else value


def _loop_id(kind: str, name: str, generation: int = 0) -> str:
    """The scope of a loop's iterations without their index: `<kind>:<name>`, with `~<generation>` once an
    automatic undo voided it `generation` times."""
    return f"{kind}:{escape(name)}{'' if generation == 0 else f'~{generation}'}"


class Events(Sequence[Any]):
    """The payloads of the events of one name sent to the case, oldest first, as
    `ctx.events` returns them. The events are read when the sequence is first
    used, as a read of the code that called `ctx.events`. `ctx.each` over it
    reads only the events its sealed iterations have not consumed."""

    def __init__(self, ctx: Ctx, name: str) -> None:
        self._ctx, self.name, self._scope = ctx, name, ctx._scope
        self._items: list[Any] | None = None

    def _load(self) -> list[Any]:
        if self._items is None:
            val = self._ctx._get(events_key(self._ctx.workflow.name, self._ctx.key, self.name), scope=self._scope)
            self._items = [] if val is _ABSENT else list(val)
        return self._items

    def tail(self, start: int) -> list[Any]:
        """The events after the first `start`, read as `events_since:` without reading the others."""
        if self._items is not None:
            return self._items[start:]
        ctx = self._ctx
        val = ctx._get(events_since_key(ctx.workflow.name, ctx.key, self.name, start), scope=self._scope)
        return [] if val is _ABSENT else list(val)

    @overload
    def __getitem__(self, i: int) -> Any: ...
    @overload
    def __getitem__(self, i: slice) -> list[Any]: ...

    def __getitem__(self, i: int | slice) -> Any:
        return self._load()[i]

    def __len__(self) -> int:
        return len(self._load())

    def __iter__(self) -> Iterator[Any]:
        return iter(self._load())

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Events):
            other = other._load()
        return self._load() == other

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"Events({self.name!r}, {self._load()!r})"


class Each(Generic[T, S]):
    """The loop `ctx.each` returns. Iterate it with `async for`, and read the final
    state from `.state` after the loop."""

    def __init__(self, ctx: Ctx, name: str, items: Sequence[T], init: S) -> None:
        self._ctx, self._name, self._source, self._init = ctx, name, items, init
        self.state: S = init
        self._items: list[T] = []
        self._offset = 0  # The index of self._items[0].
        self._next: int | None = None  # The index the next __anext__ yields, once the loop started.
        self._state: Any = init
        self._seed = ""
        self._chain = ""  # The chain of the iteration before the next one.
        self._prev: str | None = None  # The scope of the iteration before the next one.
        self._generations: dict[int, int] = {}
        self._open: Iteration[T, S] | None = None
        self._open_chain = ""

    def __aiter__(self) -> Each[T, S]:
        return self

    async def __anext__(self) -> Iteration[T, S]:
        ctx = self._ctx
        if self._next is None:
            self._seed = self._chain = each_seed(ctx._input_json, to_json(self._init))
            if not (isinstance(self._source, Events) and self._resume_from_checkpoint(self._source)):
                self._start()
        else:
            self._close()
        assert self._next is not None
        i = self._next
        if i >= self._offset + len(self._items):
            self.state = self._state
            raise StopAsyncIteration
        item = self._items[i - self._offset]
        generation = self._generations.get(i, 0)
        ctx._enter(each_scope(self._name, i, generation), generation)
        self._open_chain = each_chain(self._chain, to_json(item))
        self._open = Iteration(item=item, index=i, state=self._state)
        return self._open

    def _resume_from_checkpoint(self, events: Events) -> bool:
        """Resumes after the newest sealed iteration, as the loop's checkpoint names it, over the events
        after it alone. The checkpoint read is the next iteration's, so its seal never rolls the run back.
        Returns False, reading nothing, once an iteration of the loop was voided: the loop then resumes
        from the seals of its items. Raises NeedKeys while the snapshot lacks the checkpoint or the tail,
        and StepInputChangedError when the body's input or `init` changed."""
        ctx = self._ctx
        key = checkpoint_key(ctx.workflow.name, ctx.key, _loop_id("each", self._name))
        if not ctx._knows(key):
            raise NeedKeys([key])
        val = ctx._values.get(key, _ABSENT)
        if val is not _ABSENT and val.get("status") != "done":
            return False
        start = 0 if val is _ABSENT else val["index"] + 1
        ctx._get(key, scope=each_scope(self._name, start))
        if val is not _ABSENT:
            got = val.get("input") or {}
            if got.get("seed") != self._seed:
                raise StepInputChangedError(f"loop {self._name!r}", self._seed, got.get("seed"))
            self._chain = got.get("chain")
            self._state = _decode_like(self._init, val.get("output"))
            self._prev = each_scope(self._name, start - 1)
        self._items, self._offset, self._next = events.tail(start), start, start
        return True

    def _start(self) -> None:
        """Finds the newest sealed iteration, reading seals from the last item down, and resumes after
        it with the state it left. Raises NeedKeys for every seal the snapshot lacks down to the first
        it knows is sealed, and StepInputChangedError when that iteration's chain differs, so an
        iteration is reused only while the items up to it are unchanged."""
        self._items = list(self._source)
        chains: list[str] = []
        chain = self._seed
        for item in self._items:
            chain = each_chain(chain, to_json(item))
            chains.append(chain)
        missing: list[str] = []
        top, val = -1, _ABSENT
        for i in reversed(range(len(self._items))):
            generation, val = self._item_seal(i, missing)
            self._generations[i] = generation
            if val is not _ABSENT:
                top = i
                break
        if missing:
            raise NeedKeys(missing)
        if top >= 0:
            got = val.get("input") or {}
            if got.get("chain") != chains[top]:
                raise StepInputChangedError(f"iteration {top} of {self._name!r}", chains[top], got.get("chain"))
            self._state = _decode_like(self._init, val.get("output"))
            self._prev = each_scope(self._name, top, self._generations[top])
            self._chain = chains[top]
        self._next = top + 1

    def _item_seal(self, index: int, missing: list[str]) -> tuple[int, Any]:
        """Skip voided generations; collect unknown seals so other items can be probed."""
        ctx = self._ctx
        generation = 0
        while True:
            scope = each_scope(self._name, index, generation)
            key = sealed_key(ctx.workflow.name, ctx.key, scope)
            if not ctx._knows(key):
                missing.append(key)
                return generation, _ABSENT
            val = ctx._get(key, scope=scope)
            if val is _ABSENT or val.get("status") != "voided":
                return generation, val
            generation += 1

    def _close(self) -> None:
        """Ends the open iteration: its state is its output, and the next iteration starts from it."""
        ctx, it = self._ctx, self._open
        assert it is not None and ctx._scope is not None
        if it._stop:
            raise UsageError(f"ctx.each({self._name!r}) ends when its items run out; stop() ends a ctx.loop")
        scope, out = ctx._scope, to_json(it.state)
        ctx._scopes_done[scope] = ScopeDone(
            scope=scope, output=out, input={"chain": self._open_chain, "prev": self._prev, "seed": self._seed}
        )
        ctx._leave()
        self._state = _decode_like(self._init, out)
        self._chain = self._open_chain
        self._prev = scope
        self._next = it.index + 1
        self._open = None


class Loop(Generic[S]):
    """The loop `ctx.loop` returns. Iterate it with `async for`, and read the final
    state from `.state` after the loop."""

    def __init__(self, ctx: Ctx, name: str, init: S) -> None:
        self._ctx, self._name, self._init = ctx, name, init
        self.state: S = init
        self._state: Any = init
        self._seed = ""
        self._generation = 0
        self._next: int | None = None  # The index the next __anext__ yields, once the loop started.
        self._stopped = False
        self._prev: str | None = None  # The scope of the iteration before the next one.
        self._open: Iteration[None, S] | None = None

    def __aiter__(self) -> Loop[S]:
        return self

    def _scope(self, i: int) -> str:
        return f"{_loop_id('loop', self._name, self._generation)}:{i}"

    async def __anext__(self) -> Iteration[None, S]:
        ctx = self._ctx
        if self._next is None:
            self._start()
        else:
            self._close()
        assert self._next is not None
        if self._stopped:
            self.state = self._state
            raise StopAsyncIteration
        ctx._enter(self._scope(self._next), self._generation)
        self._open = Iteration(item=None, index=self._next, state=self._state)
        return self._open

    def _start(self) -> None:
        """Resumes after the newest sealed iteration, as the loop's checkpoint names it, past every
        generation an automatic undo voided. The checkpoint read is the next iteration's, so its seal never
        rolls the run back, or the body's once the loop stopped. Raises NeedKeys while the snapshot lacks a
        checkpoint, and StepInputChangedError when the body's input or `init` changed."""
        ctx = self._ctx
        self._seed = each_seed(ctx._input_json, to_json(self._init))
        while True:
            key = checkpoint_key(ctx.workflow.name, ctx.key, _loop_id("loop", self._name, self._generation))
            if not ctx._knows(key):
                raise NeedKeys([key])
            val = ctx._values.get(key, _ABSENT)
            if val is _ABSENT or val.get("status") == "done":
                break
            ctx._get(key, scope=None)
            self._generation += 1
        top = -1
        if val is not _ABSENT:
            got = val.get("input") or {}
            if got.get("seed") != self._seed:
                raise StepInputChangedError(f"loop {self._name!r}", self._seed, got.get("seed"))
            top, out = val["index"], val.get("output") or {}
            self._state = _decode_like(self._init, out.get("state"))
            self._stopped = bool(out.get("stop"))
            self._prev = self._scope(top)
        ctx._get(key, scope=None if self._stopped else self._scope(top + 1))
        self._next = top + 1

    def _close(self) -> None:
        """Ends the open iteration: its state is its output, and the next iteration starts from it unless
        it stopped the loop."""
        ctx, it = self._ctx, self._open
        assert it is not None and ctx._scope is not None
        scope, out = ctx._scope, {"state": to_json(it.state), "stop": it._stop}
        ctx._scopes_done[scope] = ScopeDone(scope=scope, output=out, input={"seed": self._seed, "prev": self._prev})
        ctx._leave()
        self._state = _decode_like(self._init, out["state"])
        self._stopped = it._stop
        self._prev = scope
        self._next = it.index + 1
        self._open = None
