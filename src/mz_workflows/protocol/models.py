"""Wire types for the runtime/SDK protocol, version 1.

Every model forbids unknown fields and is immutable. Validators enforce the structural rules a single message
must satisfy. Rules that need more than one message (identity recomputation, snapshot coverage) live in
`verify.py`.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal, TypeAliasType

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from mz_workflows.protocol.keys import InvalidKey, is_timed, parse_key, result_key

PROTOCOL_HEADER = "Mz-Agents-Protocol"
SUPPORTED_VERSIONS = (1,)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


Version = Literal[1]

# The error the gate records on an effect it refuses for a budget declared with on_exceed "fail", followed by
# the budget's name. The SDK turns it into BudgetExceededError.
BUDGET_EXCEEDED = "budget exceeded: "
Ms = Annotated[int, Field(ge=0, description="Milliseconds, or an mz_timestamp in epoch ms")]
Name = Annotated[str, Field(min_length=1)]
Fingerprint = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
# A JSON value as wire.loads parses it: a number with a fraction or exponent is a
# Decimal, so Materialize's numeric survives exactly. pydantic's smart unions keep
# each member's exact type (bool stays bool, Decimal stays Decimal). None comes first
# because the member order is the order of the generated schema's anyOf.
JsonValue = TypeAliasType(
    "JsonValue",
    "None | bool | int | float | Decimal | str | list[JsonValue] | dict[str, JsonValue]",  # noqa: RUF036
)
JsonObject = dict[str, JsonValue]


def _check_key(key: str) -> None:
    try:
        parse_key(key)
    except InvalidKey as e:
        raise ValueError(str(e)) from None


def _unique(items: list, what: str) -> None:
    seen = set()
    for item in items:
        if item in seen:
            raise ValueError(f"duplicate {what} {item!r}")
        seen.add(item)


class SdkInfo(_Model):
    name: Name
    version: Name


class CasesDecl(_Model):
    relation: Name
    key: Name
    columns: list[Name] = []


class ViewDecl(_Model):
    relation: Name
    key: Name = Field(description="Key column")
    columns: Annotated[list[Name], Field(min_length=1)]


class WorkflowUses(_Model):
    actions: list[Name] = []
    observables: list[Name] = []
    children: list[Name] = []


class CheckDecl(_Model):
    """Marks a virtual workflow that evaluates an action's check. Its cases are
    effects, not rows: declared effects not yet admitted. Its body returns a
    bool."""

    kind: Literal["hold"]
    action: Name


class UndoDecl(_Model):
    """Marks `undo:<action>`: one case per orphaned, confirmed effect of
    `action`, keyed by its effect ID, with input `{effect_id, args, result}`.
    Its body declares the action's undo, compensating that effect."""

    action: Name


class WorkflowDecl(_Model):
    """One workflow: one body, invoked once per run of a case. A virtual workflow carries
    `check` or `undo`. `grace_ms` is how long a row may be gone from the case relation before its
    stay ends: a row back within it resumes the same case."""

    name: Name
    cases: CasesDecl | None = None
    grace_ms: Ms = 0
    check: CheckDecl | None = None
    undo: UndoDecl | None = None
    uses: WorkflowUses = WorkflowUses()

    @model_validator(mode="after")
    def _virtual_shape(self) -> WorkflowDecl:
        if self.grace_ms and self.cases is None:
            raise ValueError(f"workflow {self.name}: grace_ms needs a case relation")
        if self.undo is not None and (self.name != f"undo:{self.undo.action}" or self.cases is not None):
            raise ValueError(f"undo workflow must be named undo:{self.undo.action}, with no case relation")
        if self.check is not None:
            if self.cases is not None:
                raise ValueError(f"check workflow {self.name}: no case relation")
            if self.name != f"{self.check.kind}:{self.check.action}":
                raise ValueError(f"check workflow must be named {self.check.kind}:{self.check.action}")
        return self


class Idempotent(_Model):
    kind: Literal["idempotent"]
    ttl_ms: Ms


class NotIdempotent(_Model):
    kind: Literal["not_idempotent"]


Idempotency = Annotated[Idempotent | NotIdempotent, Field(discriminator="kind")]


class RetryPolicy(_Model):
    max_attempts: Annotated[int, Field(ge=1)] = 1
    backoff_ms: Ms = 0


def _schema_properties(schema: JsonObject) -> set[str] | None:
    props = schema.get("properties")
    return set(props) if isinstance(props, dict) else None


class BudgetDecl(_Model):
    """A limit on an action's admissions: at most `rate_count` admissions per
    `rate_ms`, and at most `value_limit` total value (each effect's spend
    `value`) per `value_ms`.

    Spend is counted per partition: the values of the args fields `per`, so
    `per=["customer_id"]` gives each customer a budget of its own. With no `per`,
    one partition covers every effect of the action, across cases and
    workflows. An effect over a limit waits at the gate (`on_exceed="wait"`) or
    is refused, ending `failed` with nothing written (`on_exceed="fail"`).
    Effects that ended `failed` never count, and compensated ones count only
    with `count_undone`."""

    name: Name = "budget"
    per: list[Name] = []
    rate_count: Annotated[int, Field(ge=1)] | None = None
    rate_ms: Ms | None = None
    value_limit: float | None = None
    value_ms: Ms | None = None
    on_exceed: Literal["wait", "fail"] = "wait"
    count_undone: bool = False

    @model_validator(mode="after")
    def _pairs(self) -> BudgetDecl:
        if (self.rate_count is None) != (self.rate_ms is None):
            raise ValueError("rate_count and rate_ms go together")
        if (self.value_limit is None) != (self.value_ms is None):
            raise ValueError("value_limit and value_ms go together")
        if self.rate_count is None and self.value_limit is None:
            raise ValueError(f"budget {self.name}: needs a rate or a value limit")
        _unique(self.per, f"budget {self.name} per field")
        return self


class ActionDecl(_Model):
    name: Name
    key: Annotated[list[Name], Field(min_length=1)]
    args_schema: JsonObject
    settle_ms: Ms = 0
    idempotency: Idempotency
    retry: RetryPolicy = RetryPolicy()
    budgets: list[BudgetDecl] = []
    on_conflict: Literal["hold", "first"] = "hold"
    undo: Name | None = Field(default=None, description="The action that reverses a confirmed effect of this one")
    update: Name | None = Field(
        default=None, description="The action that changes a confirmed effect of this one to new args in place"
    )
    detail: list[Name] = Field(
        default=[], description="Args fields an effect carries that are no part of its identity: its ID leaves them out"
    )

    @model_validator(mode="after")
    def _detail_is_no_identity(self) -> ActionDecl:
        in_key = [f for f in self.detail if f in self.key]
        if in_key:
            raise ValueError(f"action {self.name}: detail fields {in_key} are key fields")
        return self

    @model_validator(mode="before")
    @classmethod
    def _one_budget(cls, data: object) -> object:
        """Accepts the single `budget` of earlier manifests as a one-item `budgets`."""
        if isinstance(data, dict) and "budget" in data:
            data = dict(data)
            one = data.pop("budget")
            if "budgets" in data:
                raise ValueError("give budget or budgets, not both")
            data["budgets"] = [] if one is None else [one]
        return data

    @model_validator(mode="after")
    def _fields_exist(self) -> ActionDecl:
        props = _schema_properties(self.args_schema)
        if props is not None:
            for f in self.key:
                if f not in props:
                    raise ValueError(f"action {self.name}: {f!r} is not a property of args_schema")
            for b in self.budgets:
                for f in b.per:
                    if f not in props:
                        raise ValueError(f"action {self.name}: budget {b.name} per {f!r} is not in args_schema")
        _unique([b.name for b in self.budgets], f"action {self.name} budget name")
        return self

    def budget(self, name: str) -> BudgetDecl | None:
        """The budget named `name`, or None."""
        return next((b for b in self.budgets if b.name == name), None)


class ObservableDecl(_Model):
    name: Name
    version: Name
    args_schema: JsonObject = {}
    result_schema: JsonObject = {}
    retry: RetryPolicy = RetryPolicy()


class Manifest(_Model):
    protocol: Version
    sdk: SdkInfo
    code_version: Name
    workflows: list[WorkflowDecl]
    views: list[ViewDecl] = Field(
        default=[],
        description="Every relation the workflows read, one entry per "
        "relation with the union of the columns read, case relations included",
    )
    actions: list[ActionDecl] = []
    observables: list[ObservableDecl] = []

    @model_validator(mode="after")
    def _references_resolve(self) -> Manifest:
        _unique([w.name for w in self.workflows], "workflow")
        _unique([v.relation for v in self.views], "view relation")
        _unique([a.name for a in self.actions], "action")
        _unique([t.name for t in self.observables], "observable")
        actions = {a.name for a in self.actions}
        observables = {t.name for t in self.observables}
        for w in self.workflows:
            for a in w.uses.actions:
                if a not in actions:
                    raise ValueError(f"workflow {w.name} uses undeclared action {a!r}")
            for t in w.uses.observables:
                if t not in observables:
                    raise ValueError(f"workflow {w.name} uses undeclared observable {t!r}")
        for w in self.workflows:
            if w.cases is not None:
                v = self.view(w.cases.relation)
                if v is None or v.key != w.cases.key or not set(w.cases.columns) <= set(v.columns):
                    raise ValueError(
                        f"workflow {w.name}: case relation {w.cases.relation} is not in views "
                        f"with key {w.cases.key!r} and its columns"
                    )
            if w.check is not None and w.check.action not in actions:
                raise ValueError(f"check workflow {w.name} names undeclared action {w.check.action!r}")
        return self

    def workflow(self, name: str) -> WorkflowDecl | None:
        return next((w for w in self.workflows if w.name == name), None)

    def action(self, name: str) -> ActionDecl | None:
        return next((a for a in self.actions if a.name == name), None)

    def view(self, relation: str) -> ViewDecl | None:
        return next((v for v in self.views if v.relation == relation), None)

    def observable(self, name: str) -> ObservableDecl | None:
        return next((t for t in self.observables if t.name == name), None)


Scope = Annotated[str, Field(min_length=1, description="A step or iteration of the body, as the SDK names it")]


class Snapshot(_Model):
    """What a case can see at `read_at`. `values` holds present keys, `absent` names keys known to be absent.
    A key in neither is unknown, and a body that touches it answers `needs`."""

    values: dict[str, JsonValue] = {}
    absent: list[str] = []

    @model_validator(mode="after")
    def _disjoint(self) -> Snapshot:
        _unique(self.absent, "absent key")
        both = set(self.values) & set(self.absent)
        if both:
            raise ValueError(f"keys both present and absent: {sorted(both)}")
        for k in [*self.values, *self.absent]:
            _check_key(k)
        return self

    def knows(self, key: str) -> bool:
        return key in self.values or key in self.absent


class Held(_Model):
    """A peek the case's latest run made, with the value it saw: the body's peek of `key` in `scope`
    returns `value` (absent when `absent`) in place of the snapshot's. Sent when that run was pending and
    no premise made in `scope`, or a scope inside it, changed since other than what it waited on
    (`protocol.held`)."""

    key: Name
    scope: Scope | None = None
    value: JsonValue = None
    absent: bool = False

    @model_validator(mode="after")
    def _row_key(self) -> Held:
        _check_key(self.key)
        if not self.key.startswith("row:"):
            raise ValueError(f"held {self.key}: only a row: key can be peeked")
        if self.absent and self.value is not None:
            raise ValueError(f"held {self.key}: an absent value has no value")
        return self


class InvokeRequest(_Model):
    protocol: Version
    invocation_id: Annotated[str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")]
    round: Annotated[int, Field(ge=1)]
    code_version: Name
    workflow: Name
    case_id: Name
    reason: str
    read_at: Ms
    snapshot: Snapshot
    timers: dict[str, Ms] = {}
    held: list[Held] = []

    @model_validator(mode="after")
    def _timer_keys(self) -> InvokeRequest:
        for k in self.timers:
            if not is_timed(k):
                raise ValueError(f"timers key {k!r} is not an after: or race: key")
        _unique([(h.key, h.scope) for h in self.held], "held peek")
        return self


class Read(_Model):
    """A key the body read. `fire_at` is set exactly on after: and race: keys, `ref` (the raced key)
    exactly on race: keys. `scope` is the innermost step or iteration every read of the key was made in.
    `premise` is false for a peek (`Rows.peek`): a `row:` key whose change does not run the case again
    and does not keep the run from being accepted. A peek is reported once per scope it was made in, with
    that scope. A key both read and peeked is a premise, reported once."""

    key: Name
    fire_at: Ms | None = None
    ref: Name | None = None
    scope: Scope | None = None
    premise: bool = True

    @model_validator(mode="after")
    def _timed_fields(self) -> Read:
        _check_key(self.key)
        timed = is_timed(self.key)
        if timed != (self.fire_at is not None):
            raise ValueError(f"read {self.key}: fire_at is required exactly on after: and race: keys")
        if self.key.startswith("race:") != (self.ref is not None):
            raise ValueError(f"read {self.key}: ref is required exactly on race: keys")
        if self.ref is not None:
            _check_key(self.ref)
        if not self.premise and not self.key.startswith("row:"):
            raise ValueError(f"read {self.key}: only a row: key can be peeked")
        return self


class ObserveCall(_Model):
    kind: Literal["observe"]
    observable: Name
    version: Name
    args: JsonValue
    expire_after_ms: Ms | None = None


class Call(_Model):
    """An observation the body awaits and that has no recorded answer."""

    fingerprint: Fingerprint
    kind: Literal["observe"]
    request: ObserveCall
    scope: Scope | None = None


class Approval(_Model):
    fingerprint: Fingerprint
    name: Name
    queue: Name
    show: JsonValue
    material: JsonValue
    scope: Scope | None = None


class Spend(_Model):
    """What an effect spends against one budget of its action: the budget's name, the partition (budget_part
    of the args fields the budget is `per`), and the value it spends, for a value budget."""

    budget: Name
    part: str
    value: float | None = None


class Effect(_Model):
    """An effect a run declares. `maintain` holds while declared: a run of the case that stops declaring
    it has it undone. `commit` is a fact once sent. A maintained effect becomes committed at
    `commit_at_ms`, or `commit_after_ms` after it confirmed."""

    effect_id: Fingerprint
    action: Name
    key: str
    args: JsonValue
    issue: Annotated[int, Field(ge=0)] = 0
    spend: list[Spend] = []  # One entry per budget of its action: the partition it spends in, and how much.
    compensates: Fingerprint | None = None  # The effect this one undoes. Its confirmation compensates that one.
    # The effect this one reissues, an earlier issue of its action and business key: a `failed` effect the
    # body passed as `reissue=`, or an `unknown` one an operator chose to reissue. That effect yields its
    # business key to this one, and to nothing else.
    reissue_of: Fingerprint | None = None
    scope: Scope | None = None  # The innermost step or iteration every declaration of it was made in.
    mode: Literal["maintain", "commit"] = "maintain"
    # A commit's obligation (`obligation_id`): what it does once, for its row, case or business key. The
    # admission or conversion that commits it records it for the obligation.
    obligation: Fingerprint | None = None
    # The args the body asked for, when it declares an effect already recorded for the obligation with the
    # args that effect was sent with and they differ. Nothing is sent for them.
    asked: JsonValue = None
    commit_after_ms: Ms | None = None
    commit_at_ms: Ms | None = None

    @model_validator(mode="after")
    def _commit_time(self) -> Effect:
        if self.commit_after_ms is not None and self.commit_at_ms is not None:
            raise ValueError(f"effect {self.effect_id}: commit_after_ms and commit_at_ms exclude each other")
        if self.mode == "commit" and (self.commit_after_ms is not None or self.commit_at_ms is not None):
            raise ValueError(f"effect {self.effect_id}: a committed effect has no commit time")
        return self


class Child(_Model):
    """A child case the run declares. `retain_ms` is how long the child's result stays after its case seal,
    None to keep it while anything names the child."""

    workflow: Name
    case_id: Name
    input: JsonValue = None
    retain_ms: Ms | None = None
    scope: Scope | None = None


class ScopeDone(_Model):
    """A step or iteration that ended in this run: its `output`, and the `input` its identity was checked
    against (`{"args": [...]}` for a step, `{"chain", "prev"}` for an iteration). The runtime seals it once
    a strictly later recheck finds the reads made in it still current."""

    scope: Scope
    output: JsonValue = None
    input: JsonValue = None


class ErrorInfo(_Model):
    type: Name
    message: str = ""
    traceback: str | None = None


class LogEntry(_Model):
    level: Literal["debug", "info", "warning", "error"] = "info"
    msg: str
    fields: JsonObject = {}


Status = Literal["needs", "pending", "done", "failed"]


class InvokeResponse(_Model):
    """The result of one round of one invocation.

    `needs` carries only `missing`, the keys to fetch at the same `read_at` before the next round. `pending`,
    `done` and `failed` are recorded as a run. `output` and `finished` go with `done` only, `error` with
    `failed` only, and a failed run records only its reads and logs. Every emitted call or approval must
    be awaited through a `result:<fingerprint>` read or race ref. `suspended_on` goes with `pending` only
    and names at least one key: the keys read whose values made the body wait, each of them read. Most
    are absent keys whose appearance resumes it. A `row:` key there may be present, when the body waits
    for a row to change (`rows.until`).

    `sleeps_until` goes with `pending` only, and is set exactly when the run is a timed wait: every key of
    `suspended_on` is an `after:` key whose read's `fire_at` is above the request's `read_at`. It is the
    least of those `fire_at`. The engine accepts such a run as the case's decision until its deadline.
    `verify_invoke` recomputes it."""

    protocol: Version
    status: Status
    missing: list[str] = []
    reads: list[Read] = []
    calls: list[Call] = []
    approvals: list[Approval] = []
    effects: list[Effect] = []
    children: list[Child] = []
    output: JsonValue = None
    finished: bool = False
    error: ErrorInfo | None = None
    logs: list[LogEntry] = []
    suspended_on: list[str] = []
    scopes_done: list[ScopeDone] = []
    sleeps_until: Ms | None = None

    @model_validator(mode="after")
    def _shape_matches_status(self) -> InvokeResponse:
        s = self.status
        emissions = {
            "reads": self.reads,
            "calls": self.calls,
            "approvals": self.approvals,
            "effects": self.effects,
            "children": self.children,
            "logs": self.logs,
            "scopes_done": self.scopes_done,
        }
        if s == "needs":
            if not self.missing:
                raise ValueError("needs: missing must name at least one key")
            _unique(self.missing, "missing key")
            for k in self.missing:
                _check_key(k)
            set_fields = [n for n, v in emissions.items() if v]
            if self.suspended_on:
                set_fields.append("suspended_on")
            if set_fields or self.output is not None or self.finished or self.error is not None:
                raise ValueError(f"needs: only missing may be set, found {set_fields or 'output/finished/error'}")
            return self
        if self.missing:
            raise ValueError(f"{s}: missing is only allowed with needs")
        if self.finished and s != "done":
            raise ValueError(f"{s}: finished is only allowed with done")
        if (self.error is not None) != (s == "failed"):
            raise ValueError("error is required with failed and forbidden otherwise")
        if self.output is not None and s != "done":
            raise ValueError(f"{s}: output is only allowed with done")
        if (s == "pending") != bool(self.suspended_on):
            raise ValueError("suspended_on is required with pending and forbidden otherwise")
        if self.sleeps_until is not None and s != "pending":
            raise ValueError(f"{s}: sleeps_until is only allowed with pending")
        if s == "failed":
            extra = [n for n in ("calls", "approvals", "effects", "children", "scopes_done") if emissions[n]]
            if extra:
                raise ValueError(f"failed: only reads and logs count, found {extra}")

        read_keys = [r.key for r in self.reads if r.premise]
        _unique(read_keys, "read")
        _unique([(r.key, r.scope) for r in self.reads if not r.premise], "peek")
        if both := sorted({r.key for r in self.reads if not r.premise} & set(read_keys)):
            raise ValueError(f"keys both read and peeked: {both}")
        awaited = set(read_keys) | {r.ref for r in self.reads if r.ref}
        _unique(self.suspended_on, "suspended_on key")
        peeked = {r.key for r in self.reads if not r.premise}
        if waited := [k for k in self.suspended_on if k in peeked]:
            raise ValueError(f"suspended_on names keys the run only peeked: {waited}")
        unread = [k for k in self.suspended_on if k not in read_keys]
        if unread:
            raise ValueError(f"suspended_on names keys that are not read: {unread}")
        _unique([c.fingerprint for c in self.calls], "call fingerprint")
        _unique([a.fingerprint for a in self.approvals], "approval fingerprint")
        _unique([(a.scope, a.name) for a in self.approvals], "approval name")
        for fp in [c.fingerprint for c in self.calls] + [a.fingerprint for a in self.approvals]:
            if result_key(fp) not in awaited:
                raise ValueError(f"{fp} is emitted but result:{fp} is not read")
        _unique([e.effect_id for e in self.effects], "effect")
        _unique([(c.workflow, c.case_id) for c in self.children], "child")
        _unique([d.scope for d in self.scopes_done], "scope done")
        return self


class ObserveRequest(_Model):
    protocol: Version
    workflow: Name
    observable: Name
    version: Name
    args: JsonValue
    fingerprint: Fingerprint
    attempt: Annotated[int, Field(ge=1)]


class Replaced(_Model):
    """The effect an update replaces: its action, its ID, and what its body returned when it confirmed."""

    action: Name
    effect_id: Fingerprint
    result: JsonValue


class ActRequest(_Model):
    """One attempt of an admitted effect. The idempotency key is the effect ID. For an update, `action`
    is the update action, `args` the new effect's declared args, and `replaces` the effect it replaces."""

    protocol: Version
    workflow: Name
    action: Name
    effect_id: Fingerprint
    idempotency_key: Fingerprint
    args: JsonValue
    attempt: Annotated[int, Field(ge=1)]
    replaces: Replaced | None = None

    @model_validator(mode="after")
    def _key_is_effect_id(self) -> ActRequest:
        if self.idempotency_key != self.effect_id:
            raise ValueError("idempotency_key must equal effect_id")
        return self


class Ok(_Model):
    """An observable or action body succeeded. `result` is what it returned. The runtime
    records it: an observable's as the call's answer, an action's with the confirmed
    effect, where `outcome:<effect_id>` carries it."""

    status: Literal["ok"]
    result: JsonValue = None


class ObserveFailure(_Model):
    status: Literal["error"]
    error_class: Literal["retryable", "permanent"] = Field(alias="class")
    error: ErrorInfo


class ActFailure(_Model):
    status: Literal["error"]
    error_class: Literal["retryable", "permanent", "unknown"] = Field(alias="class")
    error: ErrorInfo


ObserveResponse = Annotated[Ok | ObserveFailure, Field(discriminator="status")]
ActResponse = Annotated[Ok | ActFailure, Field(discriminator="status")]
OBSERVE_RESPONSE = TypeAdapter(ObserveResponse)
ACT_RESPONSE = TypeAdapter(ActResponse)


# The most requests one `/invoke` or `/observe` batch carries. A larger batch is refused with 413 `too_large`.
MAX_BATCH = 256


class InvokeBatch(_Model):
    """The body of `POST /invoke`: invocations of distinct cases, answered in order. Items whose run has not
    started `deadline_ms` after the batch arrived are answered `deadline`."""

    protocol: Version
    deadline_ms: Ms | None = None
    requests: Annotated[list[InvokeRequest], Field(min_length=1, max_length=MAX_BATCH)]

    @model_validator(mode="after")
    def _distinct_cases(self) -> InvokeBatch:
        _unique([(r.workflow, r.case_id) for r in self.requests], "case")
        return self


class ObserveBatch(_Model):
    """The body of `POST /observe`: calls with distinct fingerprints, run concurrently and answered in order.
    A call still running `deadline_ms` after the batch arrived is cancelled and answered `deadline`."""

    protocol: Version
    deadline_ms: Ms | None = None
    requests: Annotated[list[ObserveRequest], Field(min_length=1, max_length=MAX_BATCH)]

    @model_validator(mode="after")
    def _distinct_calls(self) -> ObserveBatch:
        _unique([r.fingerprint for r in self.requests], "fingerprint")
        return self


class BatchItemError(_Model):
    """Why one item of a batch has no response. `bad_request`, `not_found` and `code_version` are the
    refusals a lone request would get as 400, 404 and 409. `internal` is a failure of the endpoint, not of
    the body, and `deadline` an item not answered by the batch's deadline."""

    type: Literal["bad_request", "not_found", "code_version", "internal", "deadline"]
    message: str = ""


class BatchItem(_Model):
    """One item's answer: exactly one of `response` (an InvokeResponse, or an observable's Ok or ObserveFailure) and
    `error`."""

    response: JsonObject | None = None
    error: BatchItemError | None = None

    @model_validator(mode="after")
    def _exactly_one(self) -> BatchItem:
        if (self.response is None) == (self.error is None):
            raise ValueError("a batch item has exactly one of response and error")
        return self


class BatchResults(_Model):
    """The body of a 200 answer to a batch: one item per request, in the requests' order."""

    protocol: Version
    results: list[BatchItem]


class HttpErrorInfo(_Model):
    """The body of a non-2xx endpoint response. `supported` lists the accepted protocol versions on a
    `protocol_version` error."""

    type: Literal["protocol_version", "bad_request", "not_found", "code_version", "unauthorized", "too_large"]
    message: str = ""
    supported: list[int] | None = None


class HttpError(_Model):
    error: HttpErrorInfo
