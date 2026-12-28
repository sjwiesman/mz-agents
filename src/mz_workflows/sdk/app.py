"""The declarations of an app also define the worker's read and call capabilities."""

from __future__ import annotations

import inspect
import json
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from functools import lru_cache
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Concatenate,
    Protocol,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    overload,
)

from pydantic import BaseModel, TypeAdapter

from mz_workflows.sdk.policy import NO_RULES, Measured, Observable, Place, RuleSet, integer, milliseconds, receipt_type
from mz_workflows.sdk.rules import Counter, Pool, Row, Rule, logical, sources
from mz_workflows.sdk.schemas import identity, plain, wire
from mz_workflows_contracts import dumps
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_host import values

if TYPE_CHECKING:
    from mz_workflows.agents import Adapter, Agent, Limits, Model, Run, Tool, Turn
    from mz_workflows.sdk.export import Bindings
    from mz_workflows.sdk.loops import Iteration, Loop
    from mz_workflows.sdk.worker import Ctx, Proposal, ReadCtx
    from mz_workflows_contracts.application_pb2 import Application
    from mz_workflows_contracts.rules_pb2 import Rules
    from mz_workflows_contracts.schema_pb2 import Identity
    from mz_workflows_host import expansion_pb2

DEFAULT_TIMEOUT = timedelta(seconds=10)

_LIVE = object()
# An integer field that a rule can use at the moment the engine decides.
Live = Annotated[int, _LIVE]

# A field of the target, several fields, or "self" for a target that is text or an integer.
type Key = str | tuple[str, ...]


NOTHING = TypeAdapter(type(None))


@lru_cache(maxsize=1024)
def _wire_bytes(of: TypeAdapter[Any]) -> bytes:
    """The wire schema of a type, serialized once because the core reads it with every value."""
    return wire(of).SerializeToString(deterministic=True)


def encode(schema: TypeAdapter[Any], value: Any) -> str:
    """The canonical text of a value, checked against the schema that the specification has for its type.

    It rejects lossy conversions before they can change the reuse key.
    """
    typed = schema.validate_python(value, strict=True)
    if plain(schema):
        # A validated value already fits the wire schema, and dumping it would change nothing.
        text = dumps(list(typed) if isinstance(typed, tuple) else typed)
        same = typed == schema.validate_json(text, strict=True)
    else:
        text = dumps(schema.dump_python(typed, mode="json", warnings="error"))
        values.validate(_wire_bytes(schema), text)
        decoded = schema.validate_json(text, strict=True)
        same = schema.dump_python(typed) == schema.dump_python(decoded)
    if not same:
        raise ValueError("value does not round-trip through the declared schema")
    return text


@dataclass(frozen=True)
class View[M: BaseModel]:
    """A view that app.view declared. Read a row with ctx.rows(view).get(key)."""

    name: str
    key: str
    model: type[M]
    readiness: str | None = None
    fields: tuple[str, ...] = ()

    def live(self, key: str) -> Row:
        """The Live fields of a row, for a rule. The engine fills them in when it decides.

            yield wait_for(rates.live("EUR").cents <= 120)

        The value can differ from what the function read with ctx.rows. While the row is missing, the
        request waits.
        """
        return Row(self, key, self.fields)


class EffectFailed(Exception):
    """An action or allocation was refused, and nothing happened.

    An await of ctx.maintain or ctx.commit raises it. Catch it and return a result, because an
    exception that leaves a workflow ends the run without one. The message says why. A commit is refused for
    good. A hold that a rule refused is tried again when the numbers change.

    Raise it in an action handler if the service refused. Do not raise it after a timeout, because
    the service may have done the work.
    """


class EffectUnknown(Exception):
    """An action may or may not have happened, for example because its request timed out.

    This is not an EffectFailed, so code that tries something else after a refusal does not run. A
    workflow that does not catch it pauses until somebody finds out, and then goes on from the same
    call. Catch it only to publish something in the meantime, and do not repeat the action under
    another key.

    Raise it in a lookup handler that cannot tell yet.
    """


@dataclass(frozen=True)
class ActionCtx:
    """What an action handler can learn about its request. Take it as the first parameter.

        id       identifies this request. Send it to the service as the idempotency key or reference
        owner    the workflow row that asked
        key      the key of the action

    The id stays the same when a lookup handler asks about the request.
    """

    id: str
    owner: str
    key: str


def handler(body):
    """Normalize an optional leading context and validate the public signature.

    It returns the arguments and receipt twice, as annotated for the schemas and then without
    constraints. Two spellings of a constraint can be unequal, so handlers are matched without them.
    """
    params = list(inspect.signature(body).parameters.values())
    hints, plain = get_type_hints(body, include_extras=True), get_type_hints(body)
    if (
        not inspect.iscoroutinefunction(body)
        or "return" not in hints
        or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty or p.name not in hints for p in params)
    ):
        raise ValueError("expected an annotated async handler with required positional arguments")
    contextual = bool(params) and plain[params[0].name] is ActionCtx

    async def invoke(ctx, *args):
        return await (body(ctx, *args) if contextual else body(*args))

    def types(of):
        return tuple(of[p.name] for p in params[int(contextual) :]), receipt_type(of["return"])

    return invoke, types(hints), types(plain)


@dataclass(eq=False)
class Action[T, R]:
    """Something a workflow can ask for, from app.action or app.allocation."""

    name: str
    key: Key
    body: Callable[..., Coroutine[Any, Any, R]] | None
    payload: TypeAdapter[T]
    result: TypeAdapter[R]

    timeout_ms: int
    rules: RuleSet = NO_RULES
    # The target and receipt without constraints. The schemas above enforce those for every handler.
    types: tuple[Any, Any] | None = None
    updater: Callable | None = None
    remover: Callable | None = None
    compensator: Callable | None = None
    finder: Callable | None = None
    lookup_ms: int = 0
    idempotent: bool = False
    inverse_of: Action | None = None
    applied_by: Action | None = None
    # The key as the specification has it.
    identity: Identity = field(init=False)

    def __post_init__(self):
        self.identity = identity(self.key, wire(self.payload))

    @property
    def local(self) -> bool:
        """The engine carries out an allocation itself, so it has no handler. Neither does its inverse."""
        return self.inverse_of.local if self.inverse_of else self.body is None

    async def invoke(self, kind: str, ctx: ActionCtx, *args: Any) -> Any:
        """Run the handler that the core chose, with the receipt before the target. A worker uses this."""
        call = {"apply": self.body, "update": self.updater, "undo": self.remover, "lookup": self.finder}[kind]
        assert call, f"the specification has no {kind} handler"
        return await call(ctx, *args)

    def _attach(self, field: str, body):
        if self.types is None or getattr(self, field) is not None:
            raise ValueError("invalid or duplicate action handler")
        target, receipt = self.types
        call, _, (args, result) = handler(body)
        expected = {"updater": ((receipt, target), receipt), "finder": ((target,), receipt)}.get(
            field, ((receipt,), type(None))
        )
        if (args, result) != expected:
            raise ValueError(f"expected {field} signature {expected}")
        setattr(self, field, call)
        return body

    def update(self, body):
        """Register how to change a hold when its target changes and its key does not.

            @book_van.update
            async def resize(number: str, booking: Booking) -> str:
                return await carrier.change(number, booking.pallets)

        It takes the receipt and the new target, and returns the new receipt. Without it a workflow that
        asks for another target waits, and the old hold stays.
        """
        return self._attach("updater", body)

    def undo(self, body):
        """Register how to end a hold. ctx.maintain needs it.

            @book_van.undo
            async def give_back(number: str) -> None:
                await carrier.cancel(number)

        It takes the latest receipt, with an optional ActionCtx before it, and returns None. Raise
        EffectFailed only if the service refuses. The hold then stays and is not undone again.
        """
        return self._attach("remover", body)

    def compensate(self, body):
        """Register how a saga reverses a commit, for example with a refund.

        It takes the receipt and returns None. A saga uses undo if this is missing. Nothing else uses it.
        """
        return self._attach("compensator", body)

    def lookup(self, *, every: timedelta = timedelta(seconds=30)):
        """Register a handler that finds out what became of a request after a timeout or a lost answer.

            @tender.lookup(every=timedelta(seconds=30))
            async def find(ctx: ActionCtx, t: Tender) -> str:
                if number := await carrier.find(reference=ctx.id):
                    return number
                raise EffectUnknown("not listed yet")

        It takes the target, with an optional ctx: ActionCtx before it. ctx.id is the one that the request
        was sent with. The workflow goes on with what this finds.

        - Return the receipt if it happened.
        - Raise EffectUnknown to be asked again.
        - Raise EffectFailed only if it did not happen and never will. A request that is still under way
          can arrive after you looked.

        Args:
            every: How long the engine waits before each attempt.
        """
        wait = milliseconds(every, minimum=1)

        def register(body):
            if self.idempotent:
                raise ValueError("an idempotent action is sent again, so it needs no lookup")
            self._attach("finder", body)
            self.lookup_ms = wait
            return body

        return register

    def identify(self, raw: str) -> tuple[T, str]:
        """Read a target from its canonical text and get its key. A worker uses this."""
        value = self.payload.validate_json(raw, strict=True)
        key = self.identity.SerializeToString(deterministic=True)
        return value, values.identify(_wire_bytes(self.payload), key, raw)

    def outcome(self, clearing: bool) -> TypeAdapter:
        """The type of the receipt, or of nothing for an undo. A worker uses this."""
        return NOTHING if clearing else self.result


@dataclass(frozen=True, kw_only=True)
class Page:
    """Let one decision settle a list of records together. Pass it as page= to app.decision.

        batch = Page(items="orders", key="id", limit=32)

        @app.decision(over=pages, uses=[limits], page=batch)
        def screen(ctx: ReadCtx, page: OrderPage) -> list[bool]: ...

    Return one value for each record, in the same order. Read a record's value with its own key, as
    in ctx.rows(screen).get(order_id). All of them become final together, or none does. Leave records that
    are already decided out of the view. A decision with a page has no rules.

        items    the list field of the row
        key      the text field that identifies a record
        limit    the most records in a list
    """

    items: str
    key: str
    limit: int

    def element(self, driver: View, result: Any) -> TypeAdapter[Any]:
        """The type of one record's value. Registration uses this."""
        integer(self.limit, minimum=1)
        field = driver.model.model_fields.get(self.items)
        records = field.annotation if field else None
        if get_origin(records) is not list or not get_args(records):
            raise ValueError("final page requires a list of driver records")
        model = get_args(records)[0]
        if not isinstance(model, type) or not issubclass(model, BaseModel):
            raise ValueError("final page items must be models")
        key = model.model_fields.get(self.key)
        if not key or key.annotation is not str:
            raise ValueError("final page requires a text key field")
        if get_origin(result) is Annotated:
            result = get_args(result)[0]
        if get_origin(result) is not list or not get_args(result):
            raise ValueError("final page requires a typed list result")
        return TypeAdapter(get_args(result)[0])

    def check(self, raw: str, row: BaseModel):
        """Results go to records by position, so the model of the row must keep their order. A worker uses
        this.
        """
        supplied = [record.get(self.key) for record in json.loads(raw)[self.items]]
        if supplied != [getattr(record, self.key) for record in getattr(row, self.items)]:
            raise ProtocolError("driver changed final identities")


@dataclass
class Uses:
    """What a function may read or call, sorted by how the engine tracks it."""

    reads: dict[str, View | Function] = field(default_factory=dict)
    calls: dict[str, Function] = field(default_factory=dict)
    observes: dict[str, Observable] = field(default_factory=dict)

    def check(self, name: str, maintain: Iterable[Action], commit: Iterable[Action]):
        """Whoever uses something that acts lists its actions too, so each header names every change."""
        for used in self.calls.values():
            for option, needs, has in (("maintain", used.maintained, maintain), ("commit", used.committed, commit)):
                if missing := [action.name for action in needs if action not in has]:
                    raise ValueError(f"{name} uses {used.name}, so it must list {', '.join(missing)} in {option}=")


@dataclass(eq=False)
class Function:
    name: str
    body: Callable[..., Any]
    driver: View | None
    reads: tuple[View | Function, ...]
    calls: tuple[Function, ...]
    observes: tuple[Observable, ...]
    args: TypeAdapter[Any]
    result: TypeAdapter[Any]

    maintained: tuple[Action, ...] = ()
    committed: tuple[Action, ...] = ()
    final: bool | Page = False
    element: TypeAdapter[Any] | None = None
    rules: RuleSet = NO_RULES

    @property
    def source(self) -> str:
        return "@" + self.name

    def inputs(self) -> dict[str, View | Function]:
        return {v.name if isinstance(v, View) else v.source: v for v in self.reads}

    def arguments(self, raw: str) -> tuple:
        if self.driver:
            row = self.driver.model.model_validate_json(raw, strict=True)
            if isinstance(self.final, Page):
                self.final.check(raw, row)
            return (row,)
        return self.args.validate_json(raw, strict=True)


class Compute[**P, R](Function):
    """What app.compute returns. Ask it with ctx.call or ctx.freeze."""

    if TYPE_CHECKING:
        body: Callable[Concatenate[Any, P], Awaitable[R]]


class Workflow[R](Function):
    """What app.workflow returns. Read a result with ctx.rows(workflow).get(key)."""

    if TYPE_CHECKING:

        def _produces(self) -> R: ...


class Decision[R](Function):
    """What app.decision returns. Read a result with ctx.rows(decision)[key], which waits until it is made.

    ctx.rows(decision).get(key) does not wait. It returns None if the decision is not made yet, and also if
    its result is None.
    """

    if TYPE_CHECKING:

        def _produces(self) -> R: ...


class Observe(Protocol):
    """Only a provider sees the measurement. Its callers get the value inside."""

    @overload
    def __call__[**P, R](self, body: Callable[P, Awaitable[Measured[R]]]) -> Observable[P, R]: ...
    @overload
    def __call__[**P, R](self, body: Callable[P, Awaitable[R]]) -> Observable[P, R]: ...


class Decide[M](Protocol):
    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], Proposal[R]]) -> Decision[R]: ...
    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], R]) -> Decision[R]: ...


class DecidePage[M](Protocol):
    """The function returns the values of a whole page, and a reader gets the one of its key."""

    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], Proposal[list[R]]]) -> Decision[R]: ...
    @overload
    def __call__[R](self, body: Callable[[ReadCtx, M], list[R]]) -> Decision[R]: ...


type Use = View | Function | Observable | Loop


def result_type(annotation: Any) -> Any:
    """A decision returns its result directly or inside a Proposal. Constraints on either apply to it."""
    from mz_workflows.sdk.worker import Proposal

    if get_origin(annotation) is Annotated:
        inner, *metadata = get_args(annotation)
        inner = result_type(inner)
        return Annotated[inner, *metadata]
    if get_origin(annotation) is Proposal:
        return get_args(annotation)[0]
    if get_origin(annotation) in (Union, UnionType):
        members = dict.fromkeys(result_type(member) for member in get_args(annotation))
        return Union[tuple(members)]  # noqa: UP007
    return annotation


class App:
    """Everything one deployment runs.

        app = App("build-1")

    Declare views first, then pools and actions, then computes and loops, and then the workflows that
    use them. Each declaration returns an object. Pass that object to uses=, maintain=, commit= and
    ctx, and not its name.

    A mistake in a declaration raises ValueError when the module is imported. What an allocation can
    depend on through other functions is checked by build_artifact, and so before a worker starts.

    Args:
        build: Names this version. Change it whenever code or configuration changes, and deploy the
            app again. The build is part of the artifact. The runtime refuses a worker whose artifact is not
            deployed, or whose handlers differ from those of the first worker with the same build.
    """

    def __init__(self, build: str):
        if not build:
            raise ValueError("a build is required")
        self.build = build
        self.views: dict[str, View] = {}
        self.pools: dict[str, Pool] = {}
        self.samplers: dict[str, Observable[..., int]] = {}
        self.counters: dict[str, Counter] = {}
        self.functions: dict[str, Function] = {}
        self.actions: dict[str, Action] = {}
        self.observables: dict[str, Observable] = {}
        self.loops: dict[str, Loop] = {}
        # The core writes what these stand for into the artifact. A worker finds the same names above.
        self.models: dict[str, Model] = {}
        self.sagas: dict[str, Callable[[], expansion_pb2.Saga]] = {}
        self.agents: dict[str, Callable[[], expansion_pb2.Agent]] = {}

    def view[M: BaseModel](self, name: str, key: str, model: type[M], *, readiness: str | None = None) -> View[M]:
        """Declare a table or view of the database that workflows can read.

            class Hall(BaseModel):
                hall: str
                seats: Live

            halls = app.view("app.halls", "hall", Hall)

        Rules can use a field annotated Live. It must be an integer. In Python it is an ordinary int with
        the value that the function read. A rule gets the value at the moment the engine decides.

        Args:
            name: With its schema, as in app.halls.
            key: The column that identifies a row. It is unique text without nulls. If rows need more
                than one column, build the key in SQL, as in job || '/' || page. While several rows
                have a key, whatever needs it fails, and mw.failures names the view and the key.
            model: The columns to read. Leave out what no function needs, because a change to a listed
                column runs the workflow again.
            readiness: A view with a single row whose column ready says whether the data is complete.
                Use it if missing rows could mean a backfill.
        """
        # The engine calls a live field view.field/key, and the prefix before a colon marks an undo.
        if not name or name[0] == "@" or "/" in name or ":" in name or name in self.views or not model.model_fields:
            raise ValueError(f"invalid or duplicate input: {name}")
        fields = tuple(k for k, info in model.model_fields.items() if any(m is _LIVE for m in info.metadata))
        for column in fields:
            self._whole(model, column)
        view = View(name, key, model, readiness, fields)
        self.views[name] = view
        return view

    @staticmethod
    def _whole(model: type[BaseModel], name: str):
        info = model.model_fields.get(name)
        if name.startswith("_") or info is None or info.annotation is not int:
            raise ValueError(f"{name} must be an integer field of the view")

    def _name(self, name: str):
        if not name or "/" in name or ":" in name or name in self.pools or name in self.counters:
            raise ValueError(f"invalid or duplicate pool or counter: {name}")

    def pool(
        self,
        name: str,
        *,
        over: View | Observable[..., int] | None = None,
        limit: str | int = 0,
        price: str | None = None,
        window: timedelta | None = None,
        reusable: bool = False,
    ) -> Pool:
        """Declare something that can run out, such as stock, seats, credit, tokens or connections.

            seats = app.pool("seats", over=halls, limit="seats")     # one limit for each hall
            slots = app.pool("slots", limit=2, reusable=True)        # at most 2 calls at once
            tokens = app.pool("tokens", limit=100_000, window=timedelta(minutes=1))
            placed = app.pool("placed", limit=1)                     # one for each key

        Rules take from it, as in seats.take("west", 3). Each key has a balance of its own. Use a counter
        for something without a limit.

        The limit is the whole supply. The engine subtracts what requests took, so the view must not.

        While a key has no row in the view, requests for it wait and are not refused. If a caller can
        make up a key, read the row first.

        Args:
            over: The view with the limit of each key. It can also be an observable that asks a provider
                how much is left. That needs a ttl, takes no other option here, and only works with an
                allocation that has applied_by.
            limit: A number, or the name of a field of that view. Declare the field as Live and not as
                int, as in seats: Live. Without a limit the pool starts empty, and rules fill it with add.
            price: The name of a Live field with the value of one unit. The limit then counts value, and
                the engine values everything taken at the current price.
            window: What was taken comes back this long after the decision is made or the call ends.
            reusable: What was taken comes back as soon as the call or review ends.
        """
        self._name(name)
        if isinstance(over, Observable):
            self._sampled(over)
            if limit or price or window or reusable:
                raise ValueError("a sampled pool takes no other options")
            self.pools[name] = Pool(name, sampled=True)
            self.samplers[name] = over
            return self.pools[name]
        window_ms = milliseconds(window)
        if reusable and window_ms:
            raise ValueError("a pool is reusable or has a window")
        if over is not None and self.views.get(over.name) is not over:
            raise ValueError("unknown view")
        fields = [f for f in (limit, price) if isinstance(f, str)]
        if over is not None:
            if not fields:
                raise ValueError("a pool over a view needs a limit or price field")
            for column in fields:
                self._whole(over.model, column)
                if column not in over.fields:
                    raise ValueError(f"annotate {column} as Live in the model of {over.name}")
        if isinstance(limit, int):
            integer(limit)
        self.pools[name] = Pool(name, over, limit, price, window_ms, reusable)
        return self.pools[name]

    def counter(self, name: str, *, window: timedelta | None = None) -> Counter:
        """Declare something to count, such as failures or bookings. It has no limit of its own.

            failures = app.counter("failures", window=timedelta(seconds=10))

        Rules add to it and test it. Each addition lasts for the window, or forever without one.
        """
        self._name(name)
        self.counters[name] = Counter(name, milliseconds(window))
        return self.counters[name]

    def _sampled(self, over: Observable):
        if self.observables.get(over.name) is not over:
            raise ValueError("expected a registered observable")
        if over.ttl_ms is None or over.rules.policy is not None:
            raise ValueError("a sampled pool needs an observable with a TTL and no rules")
        hints = get_type_hints(over.body)
        args = tuple(hints[k] for k in inspect.signature(over.body).parameters)
        if args != (str,) or hints["return"] is not int:
            raise ValueError("a sampled pool needs an observable that maps (key: str) to int")

    def request_rules(self, rules: RuleSet, *args: Any) -> Rules | None:
        """Evaluate the rules of one exact request for the runtime, or return None if it takes none. A worker
        uses this.

        The names on the wire stand for the pools, counters and views of this app. Another app may use
        the same names, so everything that the rules read or change has to belong to this one.
        """
        if rules.policy is None:
            return None
        found = list(rules.policy(*args))
        named = logical(found)
        known = {id(source) for part in (self.pools, self.counters, self.views) for source in part.values()}
        for source in sources(found):
            if id(source) not in known:
                raise ValueError(f"unknown pool, counter or view: {source.name}")
        return named

    def allocation[T](
        self,
        *,
        key: Key | None = None,
        applied_by: Action | None = None,
        wait: bool = False,
        place: Place | None = None,
    ) -> Callable[[Callable[[T], Iterable[Rule]]], Action[T, T]]:
        """Register something the engine sets aside itself, such as stock, a seat or credit.

        Use it when nothing outside has to change. Use app.action to call a provider.

            @app.allocation(key="id")
            def reserve(cart: Cart):
                yield stock.take(cart.sku, cart.units)
                yield credit.take(cart.buyer, cart.cents)

        The function takes the target and yields rules. It is a plain function and sees no live value.
        All of it is taken together, or nothing is. A workflow uses it with ctx.maintain or ctx.commit
        like any action, and the receipt is the target. It needs no undo handler.

        Give the target a model of its own with only what is set aside. If it is the whole row, an edit to
        a note or a status makes it a different request.

        It keeps what it takes, so it cannot use a pool with a window or a reusable one, pool.add,
        otherwise or estimate. Rules are tested when it is granted and not again. If it depends on
        another hold, take both in one allocation, because the other one could end first.

        A workflow that uses one cannot depend on the results of other workflows or on an observable with
        a ttl. Decisions are fine.

        Args:
            key: Names what is set aside, across all workflows. Required unless applied_by is set. It is
                a field of the target, a tuple of fields, or "self" if the target is text or an integer.
                To let a case try several places in turn, use a key for each, as in ("load", "dock"). A
                pool with a limit of 1 for each case then keeps it from getting two.
            wait: If a pool is short, wait in line. Without it the await raises EffectFailed. A refused
                hold is tried again when the numbers change, but keeps no place in line.
            place: Its place in line while it waits.
            applied_by: For stock that a provider counts. The action that uses up what is set aside. The
                allocation takes its key and target from it, and goes first in the workflow.
        """
        if applied_by is not None:
            if (
                key is not None
                or self.actions.get(applied_by.name) is not applied_by
                or applied_by.types is None
                or applied_by.remover
                or applied_by.compensator
                or applied_by.updater
            ):
                raise ValueError("expected one unpaired, commit-only provider and no separate key")
            key = applied_by.key

        def register(body) -> Action:
            name = body.__name__
            params = list(inspect.signature(body).parameters.values())
            hints = get_type_hints(body, include_extras=True)
            if (
                not name.isidentifier()
                or name in self.actions
                or key is None
                or len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or params[0].default is not inspect.Parameter.empty
                or params[0].name not in hints
            ):
                raise ValueError("expected a unique synchronous allocation with one typed target")
            target = TypeAdapter(hints[params[0].name])
            if applied_by and any(a.applied_by is applied_by for a in self.actions.values()):
                raise ValueError("a provider can apply only one allocation")
            if applied_by and (
                not applied_by.types
                or applied_by.types[0] != get_type_hints(body)[params[0].name]
                or wire(applied_by.payload) != wire(target)
            ):
                raise ValueError("allocation and provider must take the same target")
            rules = RuleSet.of(body, place, wait)
            action = Action(name, key, None, target, target, 0, rules, applied_by=applied_by)
            self.actions[name] = action
            return action

        return register

    def observable(
        self,
        *,
        version: str = "1",
        ttl: timedelta | None = None,
        timeout: timedelta = DEFAULT_TIMEOUT,
        rules: Callable[..., Iterable[Rule]] | None = None,
        place: Place | None = None,
        start: Callable[[], object] | None = None,
    ) -> Observe:
        """Register a call to a service that only reads. Use app.action for anything that writes.

            @app.observable(ttl=timedelta(minutes=1), rules=one_call)
            async def exchange_rate(currency: str) -> int:
                try:
                    return await bank.rate(currency)
                except bank.UnknownCurrency as exc:
                    raise ObservationFailed(str(exc)) from exc

        Workflows and computes ask it with ctx.call. Each workflow row keeps its own answer for the same
        arguments. To share one answer, let a workflow over the shared keys ask, and read its result.

        The handler runs in a worker. It takes and returns typed values.

        - Raise ObservationFailed if the service has no answer to give. The caller can catch it.
        - After any other exception or a timeout the engine asks again after a pause, three times in all.
          The workflow waits, and mw.failures then lists the question.

        Args:
            version: Part of every question. Change it to ask them all again.
            ttl: Ask again after this long. Without it an answer stays.
            timeout: How long one call can take.
            rules: Takes the arguments of the call and yields rules. The call waits until all of them
                pass. require is an error here, so use wait_for.
            place: Its place in line while it waits.
            start: A synchronous function that prepares the client, so that a missing credential fails
                at once. Each worker calls it before it connects, so it can run more than once. What it
                raises ends the worker. Building the artifact does not call it.
        """
        policy = RuleSet.of(rules, place)
        ttl_ms = None if ttl is None else milliseconds(ttl, minimum=1)
        timeout_ms = milliseconds(timeout, minimum=1)
        if not version:
            raise ValueError("observations require a version")
        if start is not None and (not callable(start) or inspect.iscoroutinefunction(start)):
            raise ValueError("start must be a synchronous function")

        def register(body) -> Observable:
            name = body.__name__
            if name in self.observables or not inspect.iscoroutinefunction(body):
                raise ValueError("expected a unique async observation")
            params = list(inspect.signature(body).parameters.values())
            if any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params):
                raise ValueError("expected required positional arguments")
            hints = get_type_hints(body, include_extras=True)
            types = tuple(hints[p.name] for p in params)
            schema = TypeAdapter(tuple[types])  # ty: ignore[invalid-type-form]
            obs = Observable(
                name,
                body,
                version,
                schema,
                TypeAdapter(receipt_type(hints["return"])),
                ttl_ms,
                timeout_ms,
                policy,
                start,
            )
            self.observables[name] = obs
            return obs

        return register

    def action(
        self,
        *,
        key: Key,
        timeout: timedelta = DEFAULT_TIMEOUT,
        rules: Callable[..., Iterable[Rule]] | None = None,
        place: Place | None = None,
        idempotent: bool = False,
    ):
        """Register a call to a service that changes something. Use app.allocation if only the engine's own
        numbers change, and app.observable for a call that only reads.

            @app.action(key="load")
            async def tender(ctx: ActionCtx, t: Tender) -> str:
                try:
                    return await carrier.book(t.load, reference=ctx.id)
                except carrier.Declined as exc:
                    raise EffectFailed(str(exc)) from exc

        The handler takes one target and returns a receipt. It can take ctx: ActionCtx before the target.
        Annotate both, because a handler with an untyped ctx is refused.
        Workflows ask for it with ctx.maintain or ctx.commit. Add handlers with undo, update, lookup and
        compensate. ctx.maintain needs undo.

        Give the target only what the request needs. If it is the whole row, an edit to a note or a status
        makes it a different request.

        - Send ctx.id to the service, so that it can recognize the request and you can look it up.
        - Raise EffectFailed only if the service refused and nothing happened.
        - After a timeout or any other exception nobody knows whether it happened. Do not turn those into
          EffectFailed. The engine sends nothing more for this key until a lookup handler or a person
          finds out. A person adds a row to mw.settlements.
        - The same goes for a worker that dies during the call.

        Args:
            key: Names what the call changes, across all workflows. It is a field of the target, a tuple
                of fields, or "self" if the target is text or an integer. Two requests with the same key
                are the same request.
            timeout: How long one call can take.
            rules: Takes the target and yields rules. The call waits while a pool is short or a wait_for
                fails. A failed require refuses it before anything is sent.
            place: Its place in line while it waits.
            idempotent: The service does the work once, however often it gets the same ctx.id, and
                answers each time with the same receipt. The engine then sends the request again when
                nobody knows whether it happened, so it needs no lookup handler. This includes update, undo
                and compensate. If the service does not keep that promise, the work happens twice.
        """
        policy = RuleSet.of(rules, place)
        timeout_ms = milliseconds(timeout, minimum=1)

        def register(body) -> Action:
            name = body.__name__
            create, (args, result), (targets, receipt) = handler(body)
            if not name.isidentifier() or name in self.actions or len(args) != 1:
                raise ValueError("expected a unique async action with one target")

            action = Action(
                name,
                key,
                create,
                TypeAdapter(args[0]),
                TypeAdapter(result),
                timeout_ms,
                policy,
                (targets[0], receipt),
                idempotent=idempotent,
            )
            self.actions[name] = action
            return action

        return register

    def workflow[M: BaseModel, R](
        self,
        *,
        over: View[M],
        uses: Iterable[Use] = (),
        maintain: Iterable[Action] = (),
        commit: Iterable[Action] = (),
    ) -> Callable[[Callable[[Ctx, M], Awaitable[R]]], Workflow[R]]:
        """Register a workflow. It gives each row of a view a result that follows every change.

            @app.workflow(over=orders, uses=[customers], maintain=[reserve], commit=[ship])
            async def fulfill(ctx: Ctx, order: Order) -> str:
                ...

        Use app.decision if a result must never change, and app.saga for steps that are reversed on
        failure.

        The function runs when a row appears and again when something it read changes. Each run says
        everything that should be true now. A hold that a run no longer asks for is undone. When the row
        leaves the view, its result and its holds go away. Commits stay.

        An exception that leaves the function ends the run without a result. The last result and the holds
        stay, and mw.failures says what went wrong. The other rows go on. The function runs again when
        something it read changes, or when somebody adds the row to mw.retries.

        It must be async and annotate its result. The name of the function names the workflow. Other
        functions read the result with ctx.rows(fulfill).get(key). Return a value and not None if readers have
        to tell "nothing" from "no such row".

        Args:
            over: The view whose rows start it.
            uses: Every view, workflow, decision, compute, observable, loop and agent the body reads or
                calls. What a compute uses comes with it.
            maintain: Every action that the body, or anything it calls, can hold.
            commit: Every action that they can commit.
        """
        maintain, commit = self._actions(maintain, commit)
        return self._register(Workflow, over, uses, maintain, commit)

    @overload
    def decision[M: BaseModel](
        self, *, over: View[M], uses: Iterable[View | Decision] = (), page: Page
    ) -> DecidePage[M]: ...
    @overload
    def decision[M: BaseModel](
        self,
        *,
        over: View[M],
        uses: Iterable[View | Decision] = (),
        rules: Callable[[M], Iterable[Rule]] | None = None,
        wait: bool = False,
        place: Place | None = None,
        page: None = None,
    ) -> Decide[M]: ...
    def decision[M: BaseModel](
        self,
        *,
        over: View[M],
        uses: Iterable[View | Decision] = (),
        rules: Callable[[M], Iterable[Rule]] | None = None,
        wait: bool = False,
        place: Place | None = None,
        page: Page | None = None,
    ) -> Decide[M] | DecidePage[M]:
        """Register a function that decides each row of a view once. The result never changes.

        Use it when the first valid answer must stand, such as a quote or who gets the last seat. Use
        app.workflow if later changes should revise the result.

            def one_seat(request: Request):
                yield seats.take(request.hall, 1)

            @app.decision(over=requests, rules=one_seat)
            def claim(ctx: ReadCtx, request: Request) -> Proposal[str]:
                return Proposal("won", otherwise="lost")

        The function is not async. It reads views and other decisions with ReadCtx, and nothing else. It
        returns the result. If it has rules, or somebody has to approve, it returns a Proposal. The
        result and everything the rules take become final together.

        The result stays when the row goes away. To decide again, use a new key. Find results in
        mw.final_outputs, or read them with ctx.rows. There rows[key] waits for the decision, and
        rows.get(key) returns None until it is made.

        Args:
            over: The view whose rows start it.
            uses: The views and decisions that the body reads.
            rules: Takes the row and yields rules. If a require fails, the otherwise result is published.
                While a wait_for fails, the decision waits.
            wait: If a pool is short, wait in line. Without it the otherwise result is published.
            place: Its place in line while it waits.
            page: Decide a list of records together. See Page.
        """
        policy = RuleSet.of(rules, place, wait)
        if page is not None and not isinstance(page, Page):
            raise ValueError("expected a Page")
        if rules is not None:
            if page is not None or not inspect.isfunction(rules):
                raise ValueError("rules require a function on a decision without a page")
            params = list(inspect.signature(rules).parameters.values())
            if (
                len(params) != 1
                or params[0].kind != inspect.Parameter.POSITIONAL_OR_KEYWORD
                or get_type_hints(rules).get(params[0].name) is not over.model
            ):
                raise ValueError("rules must take the declared driver")
        return self._register(Decision, over, uses, final=page or True, rules=policy)

    def saga(self, *, over: View, actions):
        """Register commits that are reversed in turn if a later one is refused, such as a payment and then
        a shipment.

            @app.saga(over=orders, actions=[charge, send])
            async def sell(saga: Saga, order: Order) -> str:
                payment = await saga.commit(charge, order.id)
                return await saga.commit(send, payment)

        The result is Succeeded with the returned value, Compensated or Blocked. Do not catch
        EffectFailed, because the engine handles the refusal.

        The body only commits, one step after another. It reads nothing, and its rows must stay present
        and unchanged until it ends. Use a new key for a new attempt. If two steps use the same action,
        their targets need different keys.

        If nobody knows whether a step happened, the saga waits. It goes neither on nor back.

        Args:
            over: The view whose rows start it.
            actions: Every action it commits. Each needs a compensate or an undo handler. An allocation
                needs neither.
        """
        from mz_workflows.saga import register_saga

        return register_saga(self, over, tuple(actions))

    def compute[**P, R](
        self, *, uses: Iterable[Use] = (), maintain: Iterable[Action] = (), commit: Iterable[Action] = ()
    ) -> Callable[[Callable[Concatenate[Ctx, P], Awaitable[R]]], Compute[P, R]]:
        """Register a part of a workflow that runs again on its own.

            @app.compute(uses=[receipts])
            async def received(ctx: Ctx, order: str, units: int) -> bool:
                receipt = ctx.rows(receipts).get(order)
                return receipt is not None and receipt.units >= units

        Call it with await ctx.call(received, order.id, order.units). If something it read changes, it
        runs again, and the caller runs again only if the answer differs. So return only what the caller
        needs. ctx.freeze keeps its first answer.

        A workflow is a compute that starts from a row of a view. The runtime assigns the row, and a worker
        runs the function. So a compute can do whatever a workflow can. It can hold, commit,
        sleep, and call other computes. What it asks for belongs to the row of the workflow. A hold ends
        when the compute no longer asks for it, or when nothing calls the compute any more.

        It is async and takes ctx and typed arguments. Catch EffectFailed and ObservationFailed inside it,
        because an exception that leaves a compute ends the run without a result, as in a workflow.

        Args:
            uses: What the body reads or calls. The caller lists only the compute.
            maintain: Every action that it, or anything it calls, can hold. The caller lists them too.
            commit: Every action that they can commit. The caller lists them too.
        """
        maintain, commit = self._actions(maintain, commit)
        return self._register(Compute, None, uses, maintain, commit)

    def loop[C, S, I](
        self, *, uses: Iterable[Use] = (), maintain: Iterable[Action] = (), commit: Iterable[Action] = ()
    ) -> Callable[[Callable[[C, int, S, I], Awaitable[Iteration[S]]]], Loop[S, I]]:
        """Register one step of a loop over many rows, so that a change does not repeat all of them.

            @app.loop(uses=[pages])
            async def add_page(ctx: Ctx, i: int, total: int, job: str) -> Iteration[int]:
                page = ctx.rows(pages).get(f"{job}/{i}")
                if page is None:
                    return Stop(total)
                return Continue(total + page.count)

        List the loop in uses= of the workflow or compute, and run it there with
        await ctx.loop(add_page, init=0, inputs=job.id). A plain Python loop is fine for a few
        rows, but it reads all of them again after every change.

        A step takes ctx, its position from 0, the state so far and the inputs, in that order, whatever
        their names. It returns Continue(state) or Stop(state). It cannot use variables of a surrounding
        function, so pass what it needs in inputs. Keep the state small, because every step stores it.

        Args:
            uses: What a step reads or calls. Whoever runs the loop lists only the loop.
            maintain: Every action that a step can hold. Whoever runs the loop lists them too.
            commit: Every action that a step can commit. Whoever runs the loop lists them too.
        """
        from mz_workflows.sdk.loops import build

        maintain, commit = self._actions(maintain, commit)
        return lambda body: build(self, getattr(body, "__name__", ""), body, uses, maintain, commit)

    def model(
        self,
        name: str,
        adapter: Adapter,
        *,
        rules: Callable[[Turn], Iterable[Rule]] | None = None,
        timeout: timedelta | None = None,
        place: Place | None = None,
    ) -> Model:
        """Register a model that agents share.

            claude = app.model("claude", Claude("claude-opus-5-6"), rules=turn_rules)

        Claude is in mz_workflows.agents.anthropic, OpenAI in mz_workflows.agents.openai and Scripted, for
        tests, in mz_workflows.agents.testing.

        Args:
            adapter: Connects the provider. Only workers use its credentials.
            rules: Takes a Turn and yields rules for one call, such as a token budget. All agents with
                this model share them. As for an observable, use wait_for and not require.
            timeout: How long one call can take. Two minutes by default.
            place: Its place in line while it waits.
        """
        from mz_workflows.agents.model import MODEL_TIMEOUT, register_model

        return register_model(self, name, adapter, rules, timeout or MODEL_TIMEOUT, place)

    @overload
    def tool[T](self, *, proposes: Action[T, Any]) -> Callable[[Callable[..., T]], Tool]: ...
    @overload
    def tool(
        self, *, uses: Iterable[Use] = (), maintain: Iterable[Action] = (), commit: Iterable[Action] = ()
    ) -> Callable[[Callable[..., Any]], Tool]: ...
    def tool(self, *, uses=(), maintain=(), commit=(), proposes=None) -> Any:
        """Let a model call this function. There are three kinds.

            @app.tool(maintain=[reserve])                   # acts now
            async def hold_dock(ctx: Ctx, case: Load, dock: str) -> str:
                \"\"\"Hold a dock for this load. If it is full, try another.\"\"\"
                await ctx.maintain(reserve, Slot(load=case.id, dock=dock))
                return "Held."

            @app.tool(uses=[docks])                         # looks something up
            async def dock_size(ctx: ReadCtx, dock: str) -> int:
                \"\"\"How many loads fit at a dock.\"\"\"
                row = ctx.rows(docks).get(dock)
                if row is None:
                    raise ToolError(f"There is no dock {dock}.")
                return row.spaces

            @app.tool(proposes=purchase)                    # leaves it to the workflow
            def suggest_part(case: Shortage, part: str) -> Purchase:
                \"\"\"Suggest a part to buy.\"\"\"
                return Purchase(shortage=case.id, part=part)

        The first parameters can be ctx and then case, under exactly those names. The model sees neither.
        case is the row or case of the run. The model fills in every other parameter, even one with the
        type of the row. So take from case whatever the model must not choose. Annotate everything.

        The docstring is required. The model reads it to decide when to call the tool.

        An action that fails needs no try. The model hears why, as it does after a ToolError, and the run
        goes on. In one run each action key can be asked for once, with one target. If the model can try
        several, the key must contain its choice, as in key=("load", "dock"). A tool can call another
        agent that is listed in uses=.

        Args:
            uses: What it reads or calls.
            maintain: The actions that it, or anything it calls, can hold.
            commit: The actions that they can commit.
            proposes: The action whose target it returns. Nothing is carried out. The workflow gets the
                targets from Run.proposed. It takes no ctx and nothing else can be listed.
        """
        from mz_workflows.agents.tools import build_tool

        return lambda body: build_tool(body, uses, maintain, commit, proposes)

    @overload
    def agent[M: BaseModel, T: BaseModel](
        self,
        name: str,
        *,
        over: View[M],
        prompt: Callable[[M], str],
        model: Model,
        output: type[T],
        instructions: str,
        tools: Sequence[Tool] = (),
        maintain: Sequence[Action] = (),
        commit: Sequence[Action] = (),
        account: Callable[[M], str] | None = None,
        limits: Limits | None = None,
    ) -> Workflow[Run[T]]: ...
    @overload
    def agent[B: BaseModel, T: BaseModel](
        self,
        name: str,
        *,
        case: type[B],
        model: Model,
        output: type[T],
        instructions: str,
        tools: Sequence[Tool] = (),
        account: Callable[[B], str] | None = None,
        limits: Limits | None = None,
    ) -> Agent[B, T]: ...
    def agent(
        self,
        name: str,
        *,
        model: Model,
        output: Any,
        instructions: str,
        over: View | None = None,
        prompt: Any = None,
        case: Any = None,
        tools: Sequence[Tool] = (),
        maintain: Sequence[Action] = (),
        commit: Sequence[Action] = (),
        account: Any = None,
        limits: Limits | None = None,
    ) -> Any:
        """Register an agent. A model chooses its steps, one tool call after another.

            dispatcher = app.agent(
                "dispatcher",
                over=loads,
                prompt=lambda load: load.notes,
                model=claude,
                output=Plan,
                instructions="Hold one dock. If one is refused, try the next.",
                tools=[hold_dock],
                maintain=[reserve],
            )

        With over and prompt it is a workflow. Each row gets a run, and the result is a Run. With case it
        is a function. Another function lists it in uses= and runs it with
        await ctx.call(agent, case, prompt).

        The model sees the instructions, the prompt, the tools and their results. A change that none of
        them shows asks the model nothing. When something a tool read or was refused changes, the run goes
        on from that call.

        Let rules and tools enforce what must hold. A model can ignore its instructions.

        Args:
            over: The view whose rows start a run. Needs prompt.
            prompt: Turns the row into the question.
            model: What app.model returned, and not the adapter itself.
            case: The type of the case, in place of over. The prompt comes with each call.
            output: A Pydantic model for the final answer. The model must match it.
            instructions: The same for every run.
            maintain, commit: With over, every action its tools can take. With case, list them on the
                workflow that calls the agent.
            account: Says who pays for a run, for the rules of the model.
            limits: When to stop a run.
        """
        from mz_workflows.agents.agent import register_agent

        return register_agent(
            self,
            name,
            model=model,
            output=output,
            instructions=instructions,
            over=over,
            prompt=prompt,
            case=case,
            tools=tools,
            maintain=maintain,
            commit=commit,
            account=account,
            limits=limits,
        )

    def _actions(
        self, maintain: Iterable[Action], commit: Iterable[Action]
    ) -> tuple[tuple[Action, ...], tuple[Action, ...]]:
        maintain, commit = tuple(maintain), tuple(commit)
        for action in (*maintain, *commit):
            if self.actions.get(action.name) is not action:
                raise ValueError("unregistered action")
            if action.inverse_of:
                raise ValueError("compensation requires a saga")
        return maintain, commit

    def _uses(self, uses: Iterable[Use]) -> Uses:
        """Resolve every grant through this application. Another one may use the same names."""
        from mz_workflows.sdk.loops import Loop

        granted = Uses()
        for item in uses:
            if isinstance(item, Loop):
                if self.loops.get(item.name) is not item:
                    raise ValueError(f"not registered with this app: {item.name}")
                granted.calls |= {part.name: part for part in (item.step, item.split)}
                continue
            match item:
                case View():
                    known = self.views.get(item.name)
                    granted.reads[item.name] = item
                case Observable():
                    known = self.observables.get(item.name)
                    granted.observes[item.name] = item
                case Function(driver=None):
                    known = self.functions.get(item.name)
                    granted.calls[item.name] = item
                case Function():
                    known = self.functions.get(item.name)
                    granted.reads[item.source] = item
                case _:
                    raise ValueError(f"cannot use {item!r}. Actions go in maintain= or commit=")
            if known is not item:
                raise ValueError(f"not registered with this app: {item.name}")
        return granted

    def _register(
        self,
        kind,
        driver,
        uses,
        maintain=(),
        commit=(),
        final: bool | Page = False,
        rules=NO_RULES,
        recursive=False,
    ):
        granted = self._uses(uses)
        if final and (
            granted.calls
            or granted.observes
            or any(not isinstance(v, View) and not v.final for v in granted.reads.values())
        ):
            raise ValueError("a decision can only use direct views and other decisions")

        def register(body):
            name = body.__name__
            if name in self.functions or not name.partition("$")[0].isidentifier() or not callable(body):
                raise ValueError(f"invalid or duplicate function: {name}")
            if inspect.iscoroutinefunction(body) == bool(final):
                raise ValueError(f"{name}: a decision is a plain function and anything else is async")
            if driver is not None and self.views.get(driver.name) is not driver:
                raise ValueError("unknown driver")
            if any(a.remover is None and not a.local for a in maintain):
                raise ValueError("maintain requires an undo handler")
            for action in (*maintain, *commit):
                if self.actions.get(action.name) is not action:
                    raise ValueError("unregistered action")
            granted.check(name, maintain, commit)
            hints = get_type_hints(body, include_extras=True)
            params = list(inspect.signature(body).parameters.values())
            if final and params and getattr(hints.get(params[0].name), "access", 0):
                raise ValueError(f"{name}: a decision only reads, so it takes ReadCtx")
            if (
                "return" not in hints
                or not params
                or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params)
            ):
                raise ValueError("expected ctx and required positional arguments")
            if any(p.name not in hints for p in params[1:]):
                raise ValueError("expected annotated arguments")
            types = tuple(hints[p.name] for p in params[1:])
            if driver and types != (driver.model,):
                raise ValueError("workflow must take the declared driver model")
            result = result_type(hints["return"]) if final else hints["return"]
            fn = kind(
                name,
                body,
                driver,
                tuple(granted.reads.values()),
                tuple(granted.calls.values()),
                tuple(granted.observes.values()),
                TypeAdapter(tuple[types]),  # ty: ignore[invalid-type-form]  # Runtime positional schema.
                TypeAdapter(result),
                tuple(maintain),
                tuple(commit),
                final,
                final.element(driver, result) if isinstance(final, Page) else None,
                rules,
            )
            if recursive:
                fn.calls += (fn,)
            self.functions[name] = fn
            return fn

        return register

    @property
    def specification(self) -> Application:
        """Everything the runtime has to know about the app, without any code. This is the decoded artifact, so
        it raises ValueError wherever build_artifact does.
        """
        from mz_workflows.sdk.export import build

        return build(self).specification

    def build_artifact(self) -> bytes:
        """Check the declarations and encode them for deployment. Equal declarations give equal bytes.

        It raises ValueError for anything the runtime cannot be told, such as a set, whose order is not
        defined. It also raises if an allocation depends on something that the engine cannot track.
        """
        from mz_workflows.sdk.export import build

        return build(self).data

    @property
    def fingerprint(self) -> str:
        """The ID of the artifact. A runtime and its workers must have the same one."""
        from mz_workflows.sdk.export import build

        return build(self).fingerprint

    @property
    def bindings(self) -> Bindings:
        """The artifact, and what a worker runs for each name in it. Both come from the same build."""
        from mz_workflows.sdk.export import bindings

        return bindings(self)
