"""Running workflow code in memory, with no engine: `run_step` and `check_stable`.

`run_step` runs a step or a whole body once against rows and answers you give it, and reports what it
declares and what it waits on. Steps and iterations run inline, and children it reaches run in memory too.

    run = run_step(choose, evidence,
                   rows={payments: {"o-1": Payment(open_chargeback=False)},
                         policy: {"default": Policy(auto_limit_cents=2500, fraud_review_over_cents=100000)}},
                   answers={"Pick a remedy": Remedy(kind="refund", amount_cents=4000, rationale="damaged")})
    assert run.status == "pending" and [r.name for r in run.requests] == ["refund"]

`check_stable` runs a body until it stops declaring new effects, letting each effect happen in between,
and fails when an effect that happened changes what the body declares:

    check_stable(wf, ticket, world={...}, answers={...}, app=APP,
                 apply={refund: lambda world, r: world.table(payments).update(
                     r.order_id, refunded_cents=r.amount_cents)})

A body runs here exactly as a worker runs it (`sdk.invoke.Invocation`), with keys fetched from memory
instead of from the engine. What is not modelled: `now` does not move, so a timer fires only when its deadline is at
or before `now` and durations never pass, there is no gate (an effect happens as soon as it is declared), and nothing is
written anywhere.
"""

from __future__ import annotations

import inspect
import sys
import uuid
import warnings
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel

from mz_workflows.protocol.held import holds, moved
from mz_workflows.protocol.keys import (
    EVENT_PAGE,
    loop_of,
    outcome_key,
    parse_key,
    result_key,
    row_id_text,
    sealed_key,
)
from mz_workflows.protocol.models import (
    Approval,
    Call,
    Child,
    Effect,
    Held,
    InvokeRequest,
    InvokeResponse,
    LogEntry,
    Snapshot,
)
from mz_workflows.protocol.objects import expand
from mz_workflows.protocol.verify import verify_invoke
from mz_workflows.sdk._fold import CHECK_FOLDS
from mz_workflows.sdk._pending import Decision
from mz_workflows.sdk.app import App
from mz_workflows.sdk.declarations import Action, Observable, StepFn, View, Workflow
from mz_workflows.sdk.errors import OutcomeUnknownError, UsageError
from mz_workflows.sdk.invoke import Invocation
from mz_workflows.sdk.jsonable import from_json, to_json
from mz_workflows.sdk.timescale import ms_of

ROOT_CASE = "case"  # The case ID a run gets unless `case_id=` names one.
MAX_FETCHES = 64  # Fetches of one invocation.
MAX_ANSWERS = 256  # Invocations of one case in one pass, each after answering what the previous one asked.
MAX_PASSES = 32  # check_stable passes, each after the effects the previous one declared happened.
MAX_DEPTH = 16  # Nesting of children.
_ABSENT = object()
_NONE = object()


class PeekWarning(UserWarning):
    """`check_stable` found a run that peeked a row (`Rows.peek`) and maintained an effect in the body: the
    effect may follow the peeked value, so it is undone and redone on some later, unrelated run of the case.
    "derives from" when running the body with the peeked rows absent changed the effect, did not declare
    it, or failed; "may derive from" when that probe found no difference."""


Rows = Mapping[View[Any], Any]


class LocalTable:
    """One relation of a LocalWorld, from `world.table(view)`: read and change its rows. Keys are Python
    values, matched by their row-ID text. Values are stored as JSON."""

    def __init__(self, world: LocalWorld, view: View[Any]) -> None:
        self.world, self.view = world, view
        self._rows = world._rows.setdefault(view.relation, {})

    def _id(self, key: Any) -> str:
        return row_id_text(key)

    def get(self, key: Any) -> Any:
        """The row with this key as the view's row model, or None."""
        data = self._rows.get(self._id(key))
        if data is None:
            return None
        return from_json(self.view.row, {c: data.get(c) for c in self.view.columns})

    def insert(self, row: Any, key: Any = None) -> None:
        """Adds or replaces a row, given as a mapping, pydantic model or dataclass. Its key is `key`, else
        the row's key column."""
        data = to_json(row)
        if key is None:
            if not isinstance(data, dict) or self.view.key not in data:
                raise ValueError(f"{self.view.relation}: pass key= or a row with its key column {self.view.key!r}")
            key = data[self.view.key]
        self._rows[self._id(key)] = dict(data)

    def update(self, key: Any, **fields: Any) -> None:
        """Sets `fields` on the row with this key. Raises KeyError when there is no such row."""
        rid = self._id(key)
        if rid not in self._rows:
            raise KeyError(f"{self.view.relation} has no row {rid!r}")
        self._rows[rid].update({c: to_json(v) for c, v in fields.items()})

    def delete(self, key: Any) -> None:
        """Removes the row with this key, if there is one."""
        self._rows.pop(self._id(key), None)


class LocalWorld:
    """The rows a body reads in memory, by relation. Built from `rows=` or `world=`, which map each view
    to its rows: a mapping from key to row, or a sequence of rows that carry the view's key column. A
    row is a mapping, pydantic model or dataclass.

        LocalWorld({orders: {"o-1": Order(total_cents=4000, tracking_no=None)}, policy: {"default": Policy(...)}})
    """

    def __init__(self, rows: Rows | None = None) -> None:
        self._rows: dict[str, dict[str, dict[str, Any]]] = {}
        self.views: list[View[Any]] = []
        for view, spec in ({} if rows is None else rows).items():
            self.add(view, spec)

    def add(self, view: View[Any], spec: Any) -> None:
        """Adds the rows `spec` of `view`, in any form the constructor takes."""
        if view not in self.views:
            self.views.append(view)
        table = self.table(view)
        if isinstance(spec, Mapping):
            for key, row in spec.items():
                table.insert(row, key=key)
        else:
            for row in spec:
                table.insert(row)

    def table(self, view: View[Any]) -> LocalTable:
        """The rows of `view`'s relation, to read and change."""
        return LocalTable(self, view)

    def value(self, relation: str, row_id: str, column: str) -> Any:
        row = self._rows.get(relation, {}).get(row_id)
        if row is None or column not in row:
            return _ABSENT
        return row[column]


@dataclass(frozen=True)
class LocalEffect:
    """An effect a run declared: its `action`, its `args` decoded into the action's args type when the
    app serves the action (else JSON), and the case that declared it."""

    action: str
    args: Any
    effect_id: str
    key: str
    workflow: str
    case_id: str
    issue: int = 0
    compensates: str | None = None


@dataclass(frozen=True)
class LocalRequest:
    """Something a run waits on that `answers` did not answer. `kind` is "person" for an approval,
    "observe" for an observation. `name` is the approval's or the observable's name. `detail` is what
    the approval shows, or the observable's args."""

    kind: Literal["person", "observe"]
    name: str
    workflow: str
    case_id: str
    detail: Any = None


@dataclass
class StepRun:
    """What one in-memory run did. `status` is "done", "pending" (it waits on something no answer
    covers) or "failed". `output` is what a done run returned, and `error` why a failed one failed.
    `effects` and `requests` cover the run and every step, iteration and child it reached. `reads` are the
    keys the run itself read, in the engine's key grammar (docs/keys.abnf), premises only; `peeks` are the
    `row:` keys it only peeked (`Rows.peek`), whose change does not run it again. `sleeps_until` is set, in epoch
    ms, for a timed wait: a pending run that waits only on timers not yet due, which the engine accepts as
    the case's decision until that deadline. `holds` lists, for a pending run that is no timed wait, the
    effects its case's standing run declared that this run does not declare: a waiting run holds them as
    they stand until it completes, so none is undone or updated meanwhile. A timed wait holds nothing: what
    it does not declare is withdrawn."""

    status: Literal["done", "pending", "failed"]
    output: Any = None
    error: str | None = None
    effects: list[LocalEffect] = field(default_factory=list)
    requests: list[LocalRequest] = field(default_factory=list)
    reads: list[str] = field(default_factory=list)
    logs: list[LogEntry] = field(default_factory=list)
    finished: bool = False
    holds: list[LocalEffect] = field(default_factory=list)
    sleeps_until: int | None = None
    peeks: list[str] = field(default_factory=list)
    stands: Any = field(default=None, repr=False)  # What the run leaves standing, for `run_step(standing=)`.

    def effects_of(self, action: Action[Any, Any] | str) -> list[Any]:
        """The args of the declared effects of `action`."""
        name = action if isinstance(action, str) else action.name
        return [e.args for e in self.effects if e.action == name]


@dataclass
class _Parts:
    """What a run declares and awaits, the sealed steps and iterations it reaches included."""

    effects: list[Effect]
    children: list[Child]
    approvals: list[Approval]
    calls: list[Call]
    reads: list[Any]


def _under(scope: str | None, outer: str) -> bool:
    """Whether `scope` is the scope `outer` or one inside it."""
    return scope is not None and (scope == outer or scope.startswith(outer + "/"))


def _name(key: Any) -> Any:
    return key.name if isinstance(key, (Action, Observable, Workflow, StepFn)) else key


def _is_answer_fn(value: Any) -> bool:
    return callable(value) and not isinstance(value, (type, BaseModel, Exception))


def _app_for(wf: Workflow, views: Sequence[View[Any]], keys: Sequence[Any]) -> App:
    """The app to run `wf` on when none is given: the one App defined at module level in the
    module of `wf`'s body that serves `wf`, else one serving `wf` and the views, actions, observables and
    workflows defined at module level there, the `views`, the declarations used as `keys`, and the undo
    of every action."""
    module = sys.modules.get(getattr(wf.body, "__module__", ""))
    found = list(vars(module).values()) if module is not None else []
    served = [e for e in found if isinstance(e, App) and e.workflow(wf.name) is wf]
    if len(served) == 1:
        return served[0]
    decls = [*found, *keys]
    workflows = list(dict.fromkeys([wf, *(d for d in decls if isinstance(d, Workflow) and d.name != wf.name)]))
    actions: list[Action[Any, Any]] = []
    todo = [d for d in decls if isinstance(d, Action)]
    while todo:
        a = todo.pop(0)
        if a not in actions:
            actions.append(a)
            if a.undo is not None:
                todo.append(a.undo)
    observables = list(dict.fromkeys(d for d in decls if isinstance(d, Observable)))
    cases = [w.cases for w in workflows if w.cases is not None]
    all_views = list(dict.fromkeys([*views, *(d for d in decls if isinstance(d, View)), *cases]))
    try:
        return App(workflows, actions=actions, observables=observables, views=all_views, code_version="local")
    except UsageError:
        # Declarations elsewhere in the module that cannot share an app: serve only what the run names.
        named = [k for k in keys if isinstance(k, Action)]
        return App(
            [wf],
            actions=[*named, *(a.undo for a in named if a.undo is not None)],
            observables=[k for k in keys if isinstance(k, Observable)],
            views=list(dict.fromkeys([*views, *cases[:1]])),
            code_version="local",
        )


class _Memory:
    """The keys of one in-memory case tree, answered from a LocalWorld and `answers`, and the cases of it
    that ran."""

    def __init__(
        self,
        app: App,
        world: LocalWorld,
        answers: Mapping[Any, Any],
        events: Mapping[str, Sequence[Any]],
        now: int,
        root: tuple[str, str],
        effects_answered: bool,
    ) -> None:
        self.app, self.world, self.now = app, world, now
        self.answers = {_name(k): v for k, v in answers.items()}
        self.events = {n: to_json(list(v)) for n, v in events.items()}
        self.root = root
        self.effects_answered = effects_answered
        self.inputs: dict[tuple[str, str], Any] = {}
        self.results: dict[str, Any] = {}  # result:<fp> values of answered calls and approvals.
        self.outcomes: dict[str, dict[str, Any]] = {}  # effect ID -> outcome: value.
        self.confirmed: list[str] = []  # Effect IDs, oldest confirmed first.
        self.sealed: dict[tuple[str, str], dict[str, Any]] = {}  # Children that finished: result:case: values.
        # Steps and iterations that ended: (workflow, case, scope) -> the sealed: value, and the run that ended it.
        self.seals: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.sealed_by: dict[tuple[str, str, str], InvokeResponse] = {}
        self.stand_ins: dict[tuple[str, str], Workflow] = {}  # Cases run by a stand-in workflow (one step alone).
        self.failed: dict[tuple[str, str], dict[str, Any]] = {}  # Children whose run failed this pass.
        self.timers: dict[str, int] = {}
        self.races: dict[str, str] = {}
        self.calls: dict[str, Call] = {}
        self.warm: dict[tuple[str, str], list[str]] = {}
        self.ran: dict[tuple[str, str], InvokeResponse] = {}  # The last run of each case this pass.
        self.last: dict[tuple[str, str], InvokeResponse] = {}  # The last run of each case in any pass.
        self.read_values: dict[tuple[str, str], dict[str, Any]] = {}
        # The last run of each case: its premises as (key, scope, value), and its peeks by (key, scope).
        self.premises: dict[tuple[str, str], list[tuple[str, str | None, Any]]] = {}
        self.peeked: dict[tuple[str, str], dict[tuple[str, str | None], Any]] = {}
        self.masked: set[str] = set()  # Keys `fetch` serves absent, for `probe_peeks`.
        self.standing: dict[tuple[str, str], Any] = {}  # standing: values, from each case's standing run.
        self.objects: dict[str, Any] = {}  # Every object a run built, by ID, in wire form.

    def new_pass(self) -> None:
        self.ran, self.read_values, self.failed = {}, {}, {}

    def value(self, key: str) -> Any:
        p = parse_key(key)
        c = p.components
        if p.prefix == "row:":
            return self.world.value(c[0], c[1], c[2])
        if p.prefix == "input:":
            return self.inputs.get((c[0], c[1]), _ABSENT)
        if p.prefix == "result:":
            return self.results.get(key, _ABSENT)
        if p.prefix == "result:case:":
            case = (c[0], c[1])
            return self.sealed.get(case, self.failed.get(case, _ABSENT))
        if p.prefix == "outcome:":
            return self.outcomes.get(c[0], _ABSENT)
        if p.prefix == "after:":
            fire = self.timers.get(key)
            return {"fired_at": fire} if fire is not None and fire <= self.now else _ABSENT
        if p.prefix == "race:":
            ref = self.races.get(key)
            won = _ABSENT if ref is None else self.value(ref)
            if won is not _ABSENT:
                return won
            fire = self.timers.get(key)
            return {"timed_out": True} if fire is not None and fire <= self.now else _ABSENT
        if p.prefix == "object:":
            return self.objects.get(c[0], _ABSENT)
        if p.prefix in ("event_count:", "event_page:"):
            events = self.events.get(c[2], []) if (c[0], c[1]) == self.root else []
            if p.prefix == "event_count:":
                return len(events) if events else _ABSENT
            page = int(c[3])
            return events[page * EVENT_PAGE : (page + 1) * EVENT_PAGE] or _ABSENT
        if p.prefix == "checkpoint:":
            return self.checkpoint(c[0], c[1], c[2])
        if p.prefix == "undoable:":
            return self.undoable(c[0], c[1])
        if p.prefix == "standing:":
            stood = self.standing.get((c[0], c[1]))
            return _ABSENT if stood is None else self.fresh(stood)
        if p.prefix == "released:":
            o = self.outcomes.get(c[0], {})
            return {"by": "undo"} if o.get("state") == "compensated" and o.get("auto") else _ABSENT
        if p.prefix == "sealed:":
            return self.seals.get((c[0], c[1], c[2]), _ABSENT)
        return _ABSENT

    def checkpoint(self, workflow: str, case_id: str, loop: str) -> Any:
        """The newest sealed iteration of `loop`, as its `checkpoint:` key holds it."""
        top = None
        for (wf, case, scope), seal in self.seals.items():
            it = loop_of(scope)
            mine = (wf, case) == (workflow, case_id) and it is not None and it[0] == loop
            if mine and it is not None and (top is None or it[1] > top[0]):
                top = (it[1], seal)
        if top is None:
            return _ABSENT
        return {"status": "done", "index": top[0], "output": top[1]["output"], "input": top[1]["input"]}

    def undoable(self, workflow: str, case_id: str) -> Any:
        """The `undoable:` value of a case: `open`, the effects its last run declares, in the run or a
        step or iteration it reaches, that compensate nothing and have no outcome (`unsent`) or are
        `unknown`, and `undoable`, the confirmed effects with an undo among them, newest confirmed
        first."""
        res = self.last.get((workflow, case_id))
        mine = {} if res is None else {e.effect_id: e for e in self.parts((workflow, case_id), res).effects}
        opened = []
        for eid, e in sorted(mine.items()):
            state = self.outcomes.get(eid, {}).get("state")
            if e.compensates is None and state in (None, "unknown"):
                scopes = [] if e.scope is None else [e.scope]
                opened.append({"effect_id": eid, "state": state or "unsent", "scopes": scopes})
        out = []
        for eid in reversed(self.confirmed):
            e = mine.get(eid)
            a = None if e is None else self.app.action(e.action)
            if e is None or a is None or a.undo is None or e.compensates is not None:
                continue
            if self.outcomes[eid]["state"] != "confirmed":
                continue
            out.append({"effect_id": eid, "action": e.action, "args": e.args, "result": self.outcomes[eid]["result"]})
        return {"open": opened, "undoable": out} if opened or out else _ABSENT

    def fetch(self, keys: list[str]) -> dict[str, Any]:
        found = {}
        for k in keys:
            v = _ABSENT if k in self.masked else self.value(k)
            if v is not _ABSENT:
                found[k] = v
        return found

    def run(self, workflow: str, case_id: str, depth: int = 0) -> InvokeResponse:
        """Runs a case until it is done or failed, or waits on something no answer covers. Children it
        waits on run first, once per pass each."""
        if depth > MAX_DEPTH:
            raise RuntimeError(f"{workflow}/{case_id}: steps and children nested more than {MAX_DEPTH} deep")
        case = (workflow, case_id)
        res: InvokeResponse | None = None
        for _ in range(MAX_ANSWERS):
            warm = self.warm.get(case, [])
            known = self.fetch(warm)
            held = self.held(case)
            res = self.invoke(
                case,
                known,
                [k for k in warm if k not in known],
                [
                    Held(key=k, scope=sc, value=None if v is _ABSENT else v, absent=v is _ABSENT)
                    for (k, sc), v in held.items()
                ],
            )
            self.premises[case] = [(r.key, r.scope, self.value(r.key)) for r in res.reads if r.premise]
            self.peeked[case] = {
                (r.key, r.scope): held.get((r.key, r.scope), self.value(r.key)) for r in res.reads if not r.premise
            }
            due = False  # A timer registered now whose deadline has passed: the case runs again and sees it fire.
            for r in res.reads:
                if r.fire_at is not None and r.key not in self.timers:
                    self.timers[r.key] = r.fire_at
                    due = due or r.fire_at <= self.now
                if r.ref is not None:
                    self.races[r.key] = r.ref
            self.warm[case] = [r.key for r in res.reads]
            self.objects.update(res.objects)
            self.last[case] = res  # What the case owns now, for `undoable:` in the next invocation.
            for c in res.calls:
                self.calls.setdefault(c.fingerprint, c)
            for d in res.scopes_done:  # Sealed at once: nothing changes in memory between runs.
                self.seals[(workflow, case_id, d.scope)] = {"status": "done", "output": d.output, "input": d.input}
                self.sealed_by[(workflow, case_id, d.scope)] = res
            if res.status == "failed" or not (self.answer(case, res, depth) or due):
                break
        assert res is not None
        self.ran.pop(case, None)
        self.ran[case] = res
        self.last[case] = res
        self.read_values[case] = {r.key: self.value(r.key) for r in res.reads if r.premise}
        if res.status == "pending":
            self.check_not_self_blocked(case, res)
        if res.status == "done" or res.sleeps_until is not None:
            # Set once the case has settled: a run does not see itself standing. A timed wait is the
            # case's decision, and keeps the output of the done run before it.
            self.standing[case] = self.stands(res, self.standing.get(case))
        return res

    def held(self, case: tuple[str, str]) -> dict[tuple[str, str | None], Any]:
        """The peeks of the case's last run that hold for its next run (`protocol.held`), by (key, scope)."""
        prev = self.last.get(case)
        if prev is None:
            return {}
        premises = self.premises.get(case, [])
        moves = moved(
            workflow=case[0],
            case_id=case[1],
            status=prev.status,
            suspended_on=prev.suspended_on,
            ended=[d.scope for d in prev.scopes_done],
            premises=premises,
            now={k: self.value(k) for k, _, _ in premises},
            sealed=lambda scope: (case[0], case[1], scope) in self.seals,
        )
        return {(k, sc): v for (k, sc), v in self.peeked.get(case, {}).items() if holds(sc, moves)}

    def probe_peeks(self, case: tuple[str, str], res: InvokeResponse) -> InvokeResponse:
        """The response of the case's body run again on the same data with the rows `res` peeked absent,
        recording nothing."""
        self.masked = {r.key for r in res.reads if not r.premise}
        try:
            warm = [r.key for r in res.reads]
            known = self.fetch(warm)
            probed = self.invoke(case, known, [k for k in warm if k not in known], check=False)
        finally:
            self.masked = set()
        return probed

    def warn_peeks(self, case: tuple[str, str], res: InvokeResponse) -> None:
        """Warns (`PeekWarning`) when `res` peeked a row and maintains an effect in the body."""
        peeks = [r.key for r in res.reads if not r.premise]
        maintained = [e for e in res.effects if e.scope is None and e.mode != "commit" and e.compensates is None]
        if not peeks or not maintained or res.status == "failed":
            return
        probed = self.probe_peeks(case, res)
        after = {(e.action, e.key): e.args for e in probed.effects}
        for e in maintained:
            derives = probed.status == "failed" or after.get((e.action, e.key)) != e.args
            how = "derives from" if derives else "may derive from (the probe found no difference)"
            warnings.warn(
                f"{case[0]}/{case[1]}: the maintained {e.action} {e.key} {how} the peeked {', '.join(peeks)}: it "
                f"is undone and redone on a later run the case makes for another reason. Commit it, or base it "
                f"only on premises",
                PeekWarning,
                stacklevel=3,
            )

    def held_by_wait(self, case: tuple[str, str], res: InvokeResponse) -> list[dict[str, Any]]:
        """The standing effects of `case` a pending run `res` does not declare, except those that failed or
        were undone: what the waiting run holds as it stands. A timed wait holds nothing."""
        stood = self.standing.get(case)
        if res.status != "pending" or res.sleeps_until is not None or stood is None:
            return []
        declared = {e.effect_id for e in self.parts(case, res).effects}
        return [
            e
            for e in stood["effects"]
            if e["effect_id"] not in declared and self.state(e) not in ("failed", "compensated")
        ]

    def state(self, standing_effect: dict[str, Any]) -> str | None:
        return self.outcomes.get(standing_effect["effect_id"], {}).get("state", standing_effect.get("state"))

    def check_not_self_blocked(self, case: tuple[str, str], res: InvokeResponse) -> None:
        """Raises AssertionError when the pending run `res` waits on an effect whose business key a standing
        effect of the same case holds with other args: the run holds that effect, so the key never frees
        and the awaited effect is never sent."""
        waits = {k.removeprefix("outcome:") for k in res.suspended_on if k.startswith("outcome:")}
        holders = [e for e in self.held_by_wait(case, res) if self.state(e) in ("confirmed", "unknown")]
        for e in self.parts(case, res).effects:
            if e.effect_id not in waits:
                continue
            for h in holders:
                if (h["action"], h["key"]) == (e.action, e.key):
                    raise AssertionError(
                        f"{case[0]}/{case[1]}: the run awaits effect {e.action} {e.key} ({e.effect_id}), which "
                        f"replaces {h['effect_id']}, a version its own case holds. A waiting run holds what earlier "
                        f"runs declared, so the key never frees and the awaited effect is never sent. Read the "
                        f"handle's `confirmed` and let the run finish instead of awaiting it"
                    )

    def fresh(self, stood: dict[str, Any]) -> dict[str, Any]:
        """`stood`, a `standing:` value, with each effect's state as it is now, as the engine serves it."""
        effects = [
            {**e, "state": self.outcomes.get(e["effect_id"], {}).get("state", e["state"])} for e in stood["effects"]
        ]
        return {**stood, "effects": effects}

    def stands(self, res: InvokeResponse, before: dict[str, Any] | None = None) -> dict[str, Any]:
        """What a done run, or a timed wait, leaves standing, as the `standing:` key holds it. A timed wait
        returned nothing, so the output is that of `before`, what stood until it."""
        effects = [
            {
                **e.model_dump(mode="json", include={"action", "key", "args", "issue", "mode"}),
                "spend": [s.model_dump(mode="json", exclude_none=True) for s in e.spend],
                "compensates": None,
                "commit_after_ms": e.commit_after_ms,
                "commit_at_ms": e.commit_at_ms,
                "obligation": e.obligation,
                "effect_id": e.effect_id,
                "state": self.outcomes.get(e.effect_id, {}).get("state"),
            }
            for e in res.effects
            if e.scope is None and e.compensates is None
        ]
        output = res.output if res.status == "done" else (None if before is None else before["output"])
        return {"output": output, "effects": sorted(effects, key=lambda e: (e["action"], e["key"], e["effect_id"]))}

    def invoke(
        self,
        case: tuple[str, str],
        values: dict[str, Any],
        absent: list[str],
        held: Sequence[Held] = (),
        *,
        check: bool = True,
    ) -> InvokeResponse:
        """Invokes the case's body on a snapshot of `values` and `absent`, fetching the other keys it reads
        from memory, with `held` the peeks of the run this one continues. With `check`, the response is
        checked as the runtime checks one before it records it: every fingerprint, effect key and effect ID
        recomputed from the manifest. A step run alone runs under a stand-in workflow the manifest does not
        hold, so it is not checked. Raises RuntimeError when the body fetches more than MAX_FETCHES times."""
        request = InvokeRequest(
            invocation_id=str(uuid.uuid4()),
            code_version=self.app.code_version,
            workflow=case[0],
            case_id=case[1],
            reason="local",
            read_at=self.now,
            snapshot=Snapshot(values=values, absent=sorted(absent)),
            held=list(held),
            folds=self.last[case].folds if case in self.last else {},
        )
        stand_in = self.stand_ins.get(case)
        invocation = Invocation(self.app, request, stand_in)
        token = CHECK_FOLDS.set(True)  # Every ctx.fold transition runs twice, and must agree with itself.
        try:
            res = invocation.run(self.fetch, max_fetches=MAX_FETCHES)
        finally:
            CHECK_FOLDS.reset(token)
        if check and stand_in is None:
            problems = verify_invoke(self.app.manifest(), invocation.request, res)
            if problems:
                raise AssertionError(f"{case[0]}/{case[1]}: the runtime would refuse this response: {problems}")
        return res

    def answer(self, case: tuple[str, str], res: InvokeResponse, depth: int) -> bool:
        """Answers what `res` waits on that `answers` or an in-memory run covers. Returns whether anything
        was answered, so the case should run again."""
        progressed = False
        for c in res.calls:
            ans = self.call_answer(c)
            if ans is not _NONE:
                self.results[result_key(c.fingerprint)] = ans
                progressed = True
        for a in res.approvals:
            key = result_key(a.fingerprint)
            if key not in self.results and a.name in self.answers:
                self.results[key] = {"result": self.decision(self.answers[a.name]), "error": None}
                progressed = True
        for child in res.children:
            ref = (child.workflow, child.case_id)
            if ref in self.sealed or ref in self.ran:
                continue
            self.inputs[ref] = child.input
            wf = self.app.workflow(child.workflow)
            if wf is not None and child.workflow in self.answers:
                self.sealed[ref] = {
                    "status": "done",
                    "output": to_json(self.answers[child.workflow]),
                    "error": None,
                    "input": child.input,
                }
                progressed = True
                continue
            if wf is None:
                continue
            out = self.run(child.workflow, child.case_id, depth + 1)
            if out.status == "done" and out.finished:
                self.sealed[ref] = {"status": "done", "output": out.output, "error": None, "input": child.input}
                progressed = True
            elif out.status == "failed":
                err = out.error
                self.failed[ref] = {
                    "status": "failed",
                    "output": None,
                    "input": child.input,
                    "error": None if err is None else f"{err.type}: {err.message}",
                }
                progressed = True
        if self.effects_answered:
            # Every declared effect with an answer happens. The case runs again only when it read the
            # effect's outcome, as on the engine: a declaration alone reads no outcome.
            read = {r.key for r in res.reads}
            for e in res.effects:
                if e.effect_id not in self.outcomes and e.action in self.answers:
                    self.settle_effect(e.action, e.effect_id, e.compensates, self.answers[e.action], applied=False)
                    progressed = progressed or outcome_key(e.effect_id) in read
        return progressed

    def call_answer(self, c: Call) -> Any:
        req = c.request
        if req.observable not in self.answers:
            return _NONE
        ans = self.answers[req.observable]
        if _is_answer_fn(ans):
            args = self.expand(req.args)
            ans = ans(*(args if isinstance(args, list) else [args]))
        if isinstance(ans, Exception):
            return {"result": None, "error": str(ans)}
        return {"result": to_json(ans), "error": None}

    def expand(self, value: Any) -> Any:
        """`value` with every History reference in it as the list of the history's values."""
        return expand(value, self.objects.__getitem__)

    @staticmethod
    def decision(ans: Any) -> dict[str, Any]:
        if isinstance(ans, Decision):
            return {"outcome": ans.outcome, "note": ans.note, "approver": ans.approver, "edited": to_json(ans.edited)}
        if ans not in ("approved", "rejected", "edited"):
            raise ValueError(f"an approval's answer is a Decision or 'approved', 'rejected' or 'edited', not {ans!r}")
        return {"outcome": ans, "note": None, "approver": "local", "edited": None}

    def settle_effect(self, action: str, eid: str, compensates: str | None, result: Any, *, applied: bool) -> None:
        """Records the effect's outcome: unknown when `result` is an OutcomeUnknownError, failed when it is
        any other exception, else confirmed with it. A confirmed effect that compensates another marks that
        one compensated."""
        if isinstance(result, OutcomeUnknownError):
            self.outcomes[eid] = {"state": "unknown", "result": None, "error": str(result)}
            return
        if isinstance(result, Exception):
            self.outcomes[eid] = {"state": "failed", "result": None, "error": str(result)}
            return
        self.outcomes[eid] = {"state": "confirmed", "result": to_json(result), "error": None}
        self.confirmed.append(eid)
        if compensates is not None and compensates in self.outcomes:
            self.outcomes[compensates] = {**self.outcomes[compensates], "state": "compensated"}

    def parts(self, case: tuple[str, str], res: InvokeResponse) -> _Parts:
        """What a run of `case` declares and awaits, with what the sealed steps and iterations it
        reaches declared and awaited in the runs that ended them. A sealed scope's declarations come
        before those of the scopes that reach it and of the run itself, so an iteration's come
        before the next iteration's."""
        out = _Parts(list(res.effects), list(res.children), list(res.approvals), list(res.calls), list(res.reads))
        seen: set[str] = set()
        todo = [r.key for r in res.reads if r.key.startswith("sealed:")]
        for r in res.reads:
            if r.key.startswith("checkpoint:"):  # Every sealed iteration of the loop.
                loop = parse_key(r.key).components[2]
                todo += [
                    sealed_key(*case, scope)
                    for (wf, cid, scope) in self.seals
                    if (wf, cid) == case and (it := loop_of(scope)) is not None and it[0] == loop
                ]
        while todo:
            scope = parse_key(todo.pop()).components[2]
            seal = self.seals.get((*case, scope))
            if scope in seen or seal is None or seal["status"] != "done":
                continue
            seen.add(scope)
            src = self.sealed_by[(*case, scope)]
            out.effects[:0] = [e for e in src.effects if _under(e.scope, scope)]
            out.children[:0] = [c for c in src.children if _under(c.scope, scope)]
            out.approvals[:0] = [a for a in src.approvals if _under(a.scope, scope)]
            out.calls[:0] = [c for c in src.calls if _under(c.scope, scope)]
            inner = [r for r in src.reads if _under(r.scope, scope)]
            out.reads[:0] = inner
            todo += [r.key for r in inner if r.key.startswith("sealed:")]
            if prev := (seal.get("input") or {}).get("prev"):
                todo.append(sealed_key(case[0], case[1], prev))
        return out

    def reached(self, root: tuple[str, str]) -> list[tuple[tuple[str, str], _Parts]]:
        """`root` and the cases its last run declares, and theirs, each by its last run with the steps and
        iterations it reaches, children first."""
        out: list[tuple[tuple[str, str], _Parts]] = []
        seen: set[tuple[str, str]] = set()

        def visit(case: tuple[str, str]) -> None:
            res = self.last.get(case)
            if case in seen or res is None:
                return
            seen.add(case)
            parts = self.parts(case, res)
            for c in parts.children:
                visit((c.workflow, c.case_id))
            out.append((case, parts))

        visit(root)
        return out

    def effects(self, root: tuple[str, str]) -> list[LocalEffect]:
        out, seen = [], set()
        for (wf, case), res in self.reached(root):
            for e in res.effects:
                if e.effect_id in seen:
                    continue
                seen.add(e.effect_id)
                a = self.app.action(e.action)
                out.append(
                    LocalEffect(
                        action=e.action,
                        args=e.args if a is None else a.decode_args(e.args),
                        effect_id=e.effect_id,
                        key=e.key,
                        workflow=wf,
                        case_id=case,
                        issue=e.issue,
                        compensates=e.compensates,
                    )
                )
        return out

    def local_effect(self, e: dict[str, Any], case: tuple[str, str]) -> LocalEffect:
        """A standing effect of `case` as a LocalEffect."""
        a = self.app.action(e["action"])
        return LocalEffect(
            action=e["action"],
            args=e["args"] if a is None else a.decode_args(e["args"]),
            effect_id=e["effect_id"],
            key=e["key"],
            workflow=case[0],
            case_id=case[1],
            issue=e.get("issue") or 0,
        )

    def requests(self, root: tuple[str, str]) -> list[LocalRequest]:
        out = []
        for (wf, case), res in self.reached(root):
            for c in res.calls:
                out.append(LocalRequest("observe", c.request.observable, wf, case, self.expand(c.request.args)))
            for a in res.approvals:
                if result_key(a.fingerprint) not in self.results:
                    out.append(LocalRequest("person", a.name, wf, case, a.show))
        return out

    def step_run(self, case: tuple[str, str]) -> StepRun:
        res = self.ran[case]
        err = res.error
        status = res.status
        return StepRun(
            status=status,
            output=self.expand(res.output),
            error=None if err is None else f"{err.type}: {err.message}",
            effects=self.effects(case),
            requests=self.requests(case),
            reads=[r.key for r in res.reads if r.premise],
            peeks=[r.key for r in res.reads if not r.premise],
            logs=list(res.logs),
            finished=res.finished,
            holds=[self.local_effect(e, case) for e in self.held_by_wait(case, res)],
            sleeps_until=res.sleeps_until,
            stands=self.fresh(self.standing[case])
            if case in self.standing and (res.status == "done" or res.sleeps_until is not None)
            else None,
        )


def _setup(
    fn: Workflow | StepFn[Any],
    args: tuple[Any, ...],
    *,
    rows: Rows | LocalWorld,
    answers: Mapping[Any, Any],
    events: Mapping[str, Sequence[Any]],
    now: datetime | None,
    app: App | None,
    case_id: str,
    apply_keys: Sequence[Any] = (),
    effects_answered: bool,
    standing: StepRun | None = None,
) -> tuple[_Memory, tuple[str, str]]:
    if isinstance(fn, Workflow):
        wf = fn
        if len(args) != 1:
            raise TypeError(f"run {wf.name}'s body with exactly one input, not {len(args)} args")
    elif isinstance(fn, StepFn):
        wf = fn.workflow
    else:
        raise TypeError(f"pass a Workflow (to run its body) or a @wf.step function, not {fn!r}")
    world = rows if isinstance(rows, LocalWorld) else LocalWorld(rows)
    if app is None:
        app = _app_for(wf, world.views, [*answers, *apply_keys])
    t = ms_of(now if now is not None else datetime.now(UTC))
    case = (wf.name, case_id)
    mem = _Memory(app, world, answers, events, t, case, effects_answered)
    if standing is not None:
        mem.standing[case] = standing.stands
    if isinstance(fn, StepFn):
        mem.stand_ins[case] = _stand_in(fn, args)
        mem.inputs[case] = None
    elif wf.cases is not None:
        world.table(wf.cases).insert(args[0], key=case_id)
    else:
        mem.inputs[case] = to_json(args[0])
    return mem, case


def _stand_in(step: StepFn[Any], args: tuple[Any, ...]) -> Workflow:
    """A workflow of the step's workflow's name whose body runs only `ctx.step(step, *args)` and
    returns what it returns, for running one step alone."""
    wf = step.workflow
    stand_in = Workflow(wf.name, children=wf._children)
    stand_in._origin = wf

    @stand_in.run
    async def body(ctx: Any, inp: Any) -> Any:
        return await ctx.step(step, *args)

    return stand_in


def run_step(
    fn: Workflow | StepFn[Any],
    *args: Any,
    rows: Rows | None = None,
    answers: Mapping[Any, Any] = {},
    now: datetime | None = None,
    events: Mapping[str, Sequence[Any]] = {},
    app: App | None = None,
    case_id: str = ROOT_CASE,
    standing: StepRun | None = None,
) -> StepRun:
    """Runs a `@wf.step` function on `args`, or a workflow's body on its one input, in memory.

        run = run_step(triage, ticket, rows={orders: {"o-1": order}},
                       answers={classify: Intent(kind="damaged", claims=[]), track: Tracking(status="lost")})
        assert run.output.intent.kind == "damaged" and run.effects == []

    `rows` maps views to their rows (see LocalWorld). A view with no entry has no rows. A workflow with
    a case relation reads its input as the row `case_id` of that relation.

    `answers` answers what the code waits on, by key:

    - an observation: the observable or its name.
    - an approval: its name, with a Decision or "approved", "rejected" or "edited".
    - an effect the code awaits: the action or its name, with the action's result.
    - a `ctx.child`: the workflow or its name, with the child's output. Without an answer, a child the
      app serves runs in memory.

    An answer that is an exception is an error result: the observation raises, the effect fails, or
    for an OutcomeUnknownError ends `unknown`.
    A callable answer is called with the observable's args for the answer.
    Steps and iterations run inline, on the same rows and answers, and one that ends is sealed at once,
    so a later run of the case reuses its result. What no answer covers
    stays unanswered, and the run is "pending" there. `events` maps an event name to its payloads, for
    `ctx.events` and `ctx.signal`. `now` is `ctx.now` (default: the wall clock). A timer or timeout whose
    deadline is at or before `now` fires, and the case runs again to see it. A later one never fires.

    `standing` is an earlier done run of the case, as `run_step` returned it: what it returned and
    declared is what `ctx.standing()` reads, and what a pending run holds (`StepRun.holds`). Without it
    nothing stands. Raises AssertionError when a pending run awaits an effect whose business key a
    standing effect of the case holds with other args: the engine would never send it.

    `app` serves the code as in production: its views, its actions' `changes=` lint and `undo=`, and
    its workflows for `ctx.child`. By default it is the App defined at module level in the body's
    module that serves the workflow. Without one, the run serves the workflow with the views, actions,
    observables and workflows defined at module level there, the views in `rows`, and the declarations used
    as keys of `answers`.

    Raises TypeError for something other than a Workflow or a step, and RuntimeError when the code reads
    keys more than MAX_FETCHES times or nests more than MAX_DEPTH children."""
    mem, case = _setup(
        fn,
        args,
        rows={} if rows is None else rows,
        answers=answers,
        events=events,
        now=now,
        app=app,
        case_id=case_id,
        effects_answered=True,
        standing=standing,
    )
    mem.run(*case)
    return mem.step_run(case)


def _describe(mem: _Memory, decl: tuple[str, str], effects: Mapping[str, LocalEffect]) -> str:
    kind, ident = decl
    if kind == "effect":
        e = effects[ident]
        return f"effect {e.action} {to_json(e.args)}"
    if kind == "approval":
        return f"approval {ident.split(':', 1)[0]!r}"
    if kind == "call":
        c = mem.calls.get(ident)
        if c is None:
            return f"call {ident}"
        return f"observation {c.request.observable}{tuple(c.request.args) if isinstance(c.request.args, list) else ''}"
    return f"child {ident}"


def _declarations(mem: _Memory, case: tuple[str, str], run: InvokeResponse) -> dict[tuple[str, str], None]:
    """What a run declares and awaits, the sealed steps and iterations it reaches included, in order:
    effects, approvals, awaited observations, and children."""
    res = mem.parts(case, run)
    out: dict[tuple[str, str], None] = {}
    for e in res.effects:
        out[("effect", e.effect_id)] = None
    for a in res.approvals:
        out[("approval", f"{a.name}:{a.fingerprint}")] = None
    for r in res.reads:
        for k in (r.key, r.ref):
            if k is not None and k.startswith("result:") and not k.startswith("result:case:"):
                fp = k.removeprefix("result:")
                if fp in mem.calls:
                    out[("call", fp)] = None
    for c in res.children:
        out[("child", f"{c.workflow}/{c.case_id}")] = None
    return out


def check_stable(
    wf: Workflow,
    input: Any,
    world: Rows | LocalWorld,
    answers: Mapping[Any, Any] = {},
    apply: Mapping[Action[Any, Any] | str, Callable[[LocalWorld, Any], Any]] = {},
    *,
    events: Mapping[str, Sequence[Any]] = {},
    app: App | None = None,
    case_id: str = ROOT_CASE,
    now: datetime | None = None,
) -> StepRun:
    """Checks that the effects a workflow's body declares do not change its mind once they happen.

    Runs the body on `input` against `world` as `run_step` does, then lets every effect it declared
    happen: `apply[action](world, args)` changes the world as the action would (an action without an
    entry changes nothing), and the effect is confirmed with what `apply` returned. Then it runs the body
    again, and repeats until a run declares no new effect. A step or iteration that finished keeps its
    result, as in the engine, so a decision made inside a step is stable.

        check_stable(wf, ticket, world={orders: {...}, payments: {...}}, answers={...},
                     apply={refund: lambda w, r: w.table(payments).update(r.order_id, refunded_cents=r.amount_cents)},
                     app=APP)

    Raises AssertionError naming the first declaration (an effect, an approval, an awaited observable
    call, a step or child) that a run no longer makes after effects happened, with the reads that changed,
    and when the body fails. An effect whose answer in `answers` is an exception fails instead of
    happening, or ends `unknown` for an OutcomeUnknownError. Returns the last run. The other arguments
    are those of `run_step`."""
    mem, case = _setup(
        wf,
        (input,),
        rows=world,
        answers=answers,
        events=events,
        now=now,
        app=app,
        case_id=case_id,
        apply_keys=list(apply),
        effects_answered=False,
    )
    applies = {_name(k): v for k, v in apply.items()}
    before: dict[tuple[str, str], dict[tuple[str, str], None]] = {}
    values: dict[tuple[str, str], dict[str, Any]] = {}
    happened: list[str] = []
    known: dict[str, LocalEffect] = {}
    for _ in range(MAX_PASSES):
        mem.new_pass()
        mem.run(*case)
        known.update({e.effect_id: e for e in mem.effects(case)})
        for cell, res in mem.ran.items():
            label = f"{cell[0]}/{cell[1]}"
            if res.status == "failed" and (cell == case or cell in before):
                err = res.error
                after = f" once {', '.join(happened)} happened" if happened else ""
                raise AssertionError(
                    f"check_stable: {label} fails{after}: {'' if err is None else f'{err.type}: {err.message}'}"
                )
            now_decl = _declarations(mem, cell, res)
            for d in before.get(cell, {}):
                if d not in now_decl:
                    changed = [
                        k
                        for k, v in mem.read_values[cell].items()
                        if k in values.get(cell, {}) and values[cell][k] != v
                    ]
                    world_keys = [k for k in changed if k.startswith(("row:", "event_count:", "event_page:"))]
                    raise AssertionError(
                        f"check_stable: once {', '.join(happened)} happened, {label} no longer declares "
                        f"{_describe(mem, d, known)}. It read {world_keys or changed or 'nothing'} "
                        f"that changed. Decide it inside a step, which is fixed once it returns, or base it only "
                        f"on facts the effect leaves unchanged"
                    )
            before[cell] = now_decl
            values[cell] = mem.read_values[cell]
        for cell, res in mem.ran.items():
            mem.warn_peeks(cell, res)
        new = [e for e in mem.effects(case) if e.effect_id not in mem.outcomes]
        if not new:
            return mem.step_run(case)
        for e in new:
            ans = mem.answers.get(e.action, _NONE)
            if isinstance(ans, Exception):
                mem.settle_effect(e.action, e.effect_id, e.compensates, ans, applied=False)
                continue
            fn = applies.get(e.action)
            result = fn(mem.world, e.args) if fn is not None else (None if ans is _NONE else ans)
            if inspect.isawaitable(result):
                raise TypeError(f"apply for {e.action} must be sync, not return an awaitable")
            mem.settle_effect(e.action, e.effect_id, e.compensates, result, applied=True)
            happened.append(f"{e.action} {to_json(e.args)}")
        # The engine runs a case again only when a premise changed: a peeked row that changed does not.
        if not any(mem.value(k) != v for vals in mem.read_values.values() for k, v in vals.items()):
            return mem.step_run(case)
    raise AssertionError(f"check_stable: {wf.name}/{case_id} still declared new effects after {MAX_PASSES} passes")
