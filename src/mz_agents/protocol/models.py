"""Wire types for the runtime/SDK protocol, version 0.

Every model forbids unknown fields and is immutable. Validators enforce the structural rules a single message
must satisfy. Rules that need more than one message (identity recomputation, snapshot coverage) live in
`verify.py`.
"""

from __future__ import annotations

from typing import Annotated, Literal, Union

from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator
from typing_extensions import TypeAliasType

from mz_agents.protocol.keys import InvalidKey, is_timed, parse_key, result_key

PROTOCOL_HEADER = "Mz-Agents-Protocol"
SUPPORTED_VERSIONS = (0,)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


Version = Literal[0]
Ms = Annotated[int, Field(ge=0, description="Milliseconds, or an mz_timestamp in epoch ms")]
Name = Annotated[str, Field(min_length=1)]
Fingerprint = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
# A JSON value as wire.loads parses it: a number with a fraction or exponent is a
# Decimal, so Materialize's numeric survives exactly. pydantic's smart unions keep
# each member's exact type (bool stays bool, Decimal stays Decimal).
JsonValue = TypeAliasType(
    "JsonValue", "Union[None, bool, int, float, Decimal, str, list[JsonValue], dict[str, JsonValue]]")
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


class StepDecl(_Model):
    name: Name
    after: Name | None = None


class ViewDecl(_Model):
    relation: Name
    key: Name | None = Field(description="Key column, or null for a single-row relation")
    columns: Annotated[list[Name], Field(min_length=1)]


class WorkflowUses(_Model):
    actions: list[Name] = []
    tools: list[Name] = []
    children: list[Name] = []


class CheckDecl(_Model):
    """Marks a virtual workflow that evaluates an action's check. Its cases are
    effects, not rows: `confirm` cases are executed effects awaiting proof, `hold`
    cases are declared effects not yet admitted. Its one step returns a bool."""

    kind: Literal["confirm", "hold"]
    action: Name


CHECK_STEP = "check"
HANDLER_STEP = "handle"


class RevisitDecl(_Model):
    """Marks `revisit:<workflow>:<step>`: one case per case of `workflow` whose
    `step` stopped declaring effects that were already admitted."""

    workflow: Name
    step: Name


class FailureDecl(_Model):
    """Marks `failed:<workflow>:<action>`: one case per failed effect of `action`
    emitted by `workflow`."""

    workflow: Name
    action: Name


class WorkflowDecl(_Model):
    name: Name
    cases: CasesDecl | None = None
    check: CheckDecl | None = None
    revisit: RevisitDecl | None = None
    on_failed: FailureDecl | None = None
    steps: Annotated[list[StepDecl], Field(min_length=1)]
    views: list[ViewDecl] = []
    uses: WorkflowUses = WorkflowUses()

    @model_validator(mode="after")
    def _steps_form_a_tree(self) -> WorkflowDecl:
        names = [s.name for s in self.steps]
        _unique(names, "step")
        roots = [s.name for s in self.steps if s.after is None]
        if len(roots) != 1:
            raise ValueError(f"workflow {self.name}: exactly one step must have after=null, found {roots}")
        for s in self.steps:
            if s.after is not None and s.after not in names:
                raise ValueError(f"step {s.name}: after={s.after!r} is not a step of {self.name}")
        # One root and one parent per step: a tree iff everything is reachable.
        children: dict[str, list[str]] = {}
        for s in self.steps:
            if s.after is not None:
                children.setdefault(s.after, []).append(s.name)
        reached, frontier = set(), [roots[0]]
        while frontier:
            n = frontier.pop()
            reached.add(n)
            frontier.extend(children.get(n, []))
        if reached != set(names):
            raise ValueError(f"workflow {self.name}: steps {sorted(set(names) - reached)} form a cycle")
        _unique([v.relation for v in self.views], "view relation")
        if self.revisit is not None or self.on_failed is not None:
            want = (f"revisit:{self.revisit.workflow}:{self.revisit.step}" if self.revisit
                    else f"failed:{self.on_failed.workflow}:{self.on_failed.action}")
            if self.name != want or self.cases is not None or [s.name for s in self.steps] != [HANDLER_STEP]:
                raise ValueError(f"handler workflow must be named {want}, with one step {HANDLER_STEP!r}")
        if self.check is not None:
            if self.cases is not None or [s.name for s in self.steps] != [CHECK_STEP]:
                raise ValueError(f"check workflow {self.name}: no case relation, and exactly one step named {CHECK_STEP!r}")
            if self.name != f"{self.check.kind}:{self.check.action}":
                raise ValueError(f"check workflow must be named {self.check.kind}:{self.check.action}")
        return self

    def step(self, name: str) -> StepDecl | None:
        return next((s for s in self.steps if s.name == name), None)

    def view(self, relation: str) -> ViewDecl | None:
        return next((v for v in self.views if v.relation == relation), None)


class WriteDecl(_Model):
    relation: Name
    key_arg: Name
    field: Name


class Idempotent(_Model):
    kind: Literal["idempotent"]
    ttl_ms: Ms


class NotIdempotent(_Model):
    kind: Literal["not_idempotent"]


Idempotency = Annotated[Union[Idempotent, NotIdempotent], Field(discriminator="kind")]


class RetryPolicy(_Model):
    max_attempts: Annotated[int, Field(ge=1)] = 1
    backoff_ms: Ms = 0


def _schema_properties(schema: JsonObject) -> set[str] | None:
    props = schema.get("properties")
    return set(props) if isinstance(props, dict) else None


class BudgetDecl(_Model):
    """Limits shared by every effect of an action, across cases and workflows: at
    most `rate_count` admissions per `rate_ms`, and at most `value_limit` total
    value (each effect's `value`) per `value_ms`."""

    rate_count: Annotated[int, Field(ge=1)] | None = None
    rate_ms: Ms | None = None
    value_limit: float | None = None
    value_ms: Ms | None = None

    @model_validator(mode="after")
    def _pairs(self) -> BudgetDecl:
        if (self.rate_count is None) != (self.rate_ms is None):
            raise ValueError("rate_count and rate_ms go together")
        if (self.value_limit is None) != (self.value_ms is None):
            raise ValueError("value_limit and value_ms go together")
        return self


class ActionDecl(_Model):
    name: Name
    key: Annotated[list[Name], Field(min_length=1)]
    args_schema: JsonObject
    settle_ms: Ms = 0
    writes: list[WriteDecl] = []
    idempotency: Idempotency
    retry: RetryPolicy = RetryPolicy()
    budget: BudgetDecl | None = None

    @model_validator(mode="after")
    def _fields_exist(self) -> ActionDecl:
        props = _schema_properties(self.args_schema)
        if props is not None:
            for f in [*self.key, *(w.key_arg for w in self.writes)]:
                if f not in props:
                    raise ValueError(f"action {self.name}: {f!r} is not a property of args_schema")
        return self


class ToolDecl(_Model):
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
    actions: list[ActionDecl] = []
    tools: list[ToolDecl] = []

    @model_validator(mode="after")
    def _references_resolve(self) -> Manifest:
        _unique([w.name for w in self.workflows], "workflow")
        _unique([a.name for a in self.actions], "action")
        _unique([t.name for t in self.tools], "tool")
        actions = {a.name for a in self.actions}
        tools = {t.name for t in self.tools}
        for w in self.workflows:
            for a in w.uses.actions:
                if a not in actions:
                    raise ValueError(f"workflow {w.name} uses undeclared action {a!r}")
            for t in w.uses.tools:
                if t not in tools:
                    raise ValueError(f"workflow {w.name} uses undeclared tool {t!r}")
        for w in self.workflows:
            if w.check is not None and w.check.action not in actions:
                raise ValueError(f"check workflow {w.name} names undeclared action {w.check.action!r}")
        # A predicted write targets a view of some workflow that uses the action.
        for a in self.actions:
            users = [w for w in self.workflows if a.name in w.uses.actions]
            for wr in a.writes:
                view = next((w.view(wr.relation) for w in users if w.view(wr.relation)), None)
                if view is None:
                    raise ValueError(f"action {a.name} writes {wr.relation}, which no workflow using it declares")
                if wr.field not in view.columns:
                    raise ValueError(f"action {a.name} writes {wr.relation}.{wr.field}, which is not a declared column")
        return self

    def workflow(self, name: str) -> WorkflowDecl | None:
        return next((w for w in self.workflows if w.name == name), None)

    def action(self, name: str) -> ActionDecl | None:
        return next((a for a in self.actions if a.name == name), None)

    def tool(self, name: str) -> ToolDecl | None:
        return next((t for t in self.tools if t.name == name), None)


class Snapshot(_Model):
    """What a case can see at `read_at`. `values` holds present keys, `absent` names keys known to be absent.
    A key in neither is unknown, and a step that touches it answers `needs`."""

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


class InvokeRequest(_Model):
    protocol: Version
    invocation_id: Annotated[str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")]
    round: Annotated[int, Field(ge=1)]
    code_version: Name
    workflow: Name
    case_id: Name
    step: Name
    reason: str
    read_at: Ms
    snapshot: Snapshot
    timers: dict[str, Ms] = {}
    models: dict[str, Name] = {}

    @model_validator(mode="after")
    def _timer_keys(self) -> InvokeRequest:
        for k in self.timers:
            if not is_timed(k):
                raise ValueError(f"timers key {k!r} is not an after:/before:/race: key")
        return self


class Read(_Model):
    """A key the step read. `fire_at` is set exactly on after:/before:/race: keys, `ref` (the raced key)
    exactly on race: keys."""

    key: Name
    fire_at: Ms | None = None
    ref: Name | None = None

    @model_validator(mode="after")
    def _timed_fields(self) -> Read:
        _check_key(self.key)
        timed = is_timed(self.key)
        if timed != (self.fire_at is not None):
            raise ValueError(f"read {self.key}: fire_at is required exactly on after:/before:/race: keys")
        if self.key.startswith("race:") != (self.ref is not None):
            raise ValueError(f"read {self.key}: ref is required exactly on race: keys")
        if self.ref is not None:
            _check_key(self.ref)
        return self


class ModelCallRequest(_Model):
    kind: Literal["model"]
    model: Name
    model_version: Name
    messages: list[JsonValue]
    output_schema: JsonObject | None = None
    params: JsonObject = {}
    salt: str | None = None


class ToolCallRequest(_Model):
    kind: Literal["tool"]
    tool: Name
    version: Name
    args: JsonValue
    fresh_for_ms: Ms | None = None


CallRequest = Annotated[Union[ModelCallRequest, ToolCallRequest], Field(discriminator="kind")]


class Call(_Model):
    fingerprint: Fingerprint
    kind: Literal["model", "tool"]
    request: CallRequest

    @model_validator(mode="after")
    def _kind_matches(self) -> Call:
        if self.kind != self.request.kind:
            raise ValueError(f"call kind {self.kind} does not match request kind {self.request.kind}")
        return self


class Approval(_Model):
    fingerprint: Fingerprint
    name: Name
    queue: Name
    show: JsonValue
    material: JsonValue


class Effect(_Model):
    effect_id: Fingerprint
    action: Name
    key: str
    args: JsonValue
    issue: Annotated[int, Field(ge=0)] = 0
    supersedes: Fingerprint | None = None  # A failed effect this one deliberately replaces.
    value: float | None = None  # What the effect spends against its action's value budget.


class Write(_Model):
    effect_id: Fingerprint
    key: Name
    val: JsonValue  # Required, and may be JSON null.

    @model_validator(mode="after")
    def _row_key(self) -> Write:
        if not self.key.startswith("row:"):
            raise ValueError(f"write {self.key}: predicted writes target row: keys")
        _check_key(self.key)
        return self


class Child(_Model):
    workflow: Name
    case_id: Name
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
    """The result of one round of one step.

    `needs` carries only `missing`, the keys to fetch at the same `read_at` before the next round. `pending`,
    `done` and `failed` are recorded as a run. `output` and `finished` go with `done` only, `error` with
    `failed` only, and a failed run records only its reads and logs. Every emitted call or approval must
    be awaited through a `result:<fingerprint>` read or race ref."""

    protocol: Version
    status: Status
    missing: list[str] = []
    reads: list[Read] = []
    calls: list[Call] = []
    approvals: list[Approval] = []
    effects: list[Effect] = []
    writes: list[Write] = []
    children: list[Child] = []
    output: JsonValue = None
    finished: bool = False
    error: ErrorInfo | None = None
    logs: list[LogEntry] = []

    @model_validator(mode="after")
    def _shape_matches_status(self) -> InvokeResponse:
        s = self.status
        emissions = {
            "reads": self.reads, "calls": self.calls, "approvals": self.approvals,
            "effects": self.effects, "writes": self.writes, "children": self.children, "logs": self.logs,
        }
        if s == "needs":
            if not self.missing:
                raise ValueError("needs: missing must name at least one key")
            _unique(self.missing, "missing key")
            for k in self.missing:
                _check_key(k)
            set_fields = [n for n, v in emissions.items() if v]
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
        if s == "failed":
            extra = [n for n in ("calls", "approvals", "effects", "writes", "children") if emissions[n]]
            if extra:
                raise ValueError(f"failed: only reads and logs count, found {extra}")

        read_keys = [r.key for r in self.reads]
        _unique(read_keys, "read")
        awaited = set(read_keys) | {r.ref for r in self.reads if r.ref}
        _unique([c.fingerprint for c in self.calls], "call fingerprint")
        _unique([a.fingerprint for a in self.approvals], "approval fingerprint")
        _unique([(a.name) for a in self.approvals], "approval name")
        for fp in [c.fingerprint for c in self.calls] + [a.fingerprint for a in self.approvals]:
            if result_key(fp) not in awaited:
                raise ValueError(f"{fp} is emitted but result:{fp} is not read")
        effect_ids = [e.effect_id for e in self.effects]
        _unique(effect_ids, "effect")
        for w in self.writes:
            if w.effect_id not in effect_ids:
                raise ValueError(f"write {w.key} belongs to undeclared effect {w.effect_id}")
        _unique([(c.workflow, c.case_id) for c in self.children], "child")
        return self


class ToolRequest(_Model):
    protocol: Version
    workflow: Name
    tool: Name
    version: Name
    args: JsonValue
    fingerprint: Fingerprint
    attempt: Annotated[int, Field(ge=1)]


class ActRequest(_Model):
    """One attempt of an admitted effect. In protocol 0 the idempotency key is the effect ID."""

    protocol: Version
    workflow: Name
    action: Name
    effect_id: Fingerprint
    idempotency_key: Fingerprint
    args: JsonValue
    attempt: Annotated[int, Field(ge=1)]

    @model_validator(mode="after")
    def _key_is_effect_id(self) -> ActRequest:
        if self.idempotency_key != self.effect_id:
            raise ValueError("protocol 0: idempotency_key must equal effect_id")
        return self


class Ok(_Model):
    status: Literal["ok"]
    result: JsonValue = None


class ToolFailure(_Model):
    status: Literal["error"]
    error_class: Literal["retryable", "permanent"] = Field(alias="class")
    error: ErrorInfo


class ActFailure(_Model):
    status: Literal["error"]
    error_class: Literal["retryable", "permanent", "unknown"] = Field(alias="class")
    error: ErrorInfo


ToolResponse = Annotated[Union[Ok, ToolFailure], Field(discriminator="status")]
ActResponse = Annotated[Union[Ok, ActFailure], Field(discriminator="status")]
TOOL_RESPONSE = TypeAdapter(ToolResponse)
ACT_RESPONSE = TypeAdapter(ActResponse)


class HttpErrorInfo(_Model):
    """The body of a non-2xx endpoint response. `supported` lists the accepted protocol versions on a
    `protocol_version` error."""

    type: Literal[
        "protocol_version", "bad_request", "not_found", "code_version", "unauthorized"
    ]
    message: str = ""
    supported: list[int] | None = None


class HttpError(_Model):
    error: HttpErrorInfo
