"""Previewing and applying a rollout: which open cases a new code version would change, and how.

A plan invokes the new version's endpoint for each open case the rollout would move, and for the steps and
iterations under it, with the reads that case's latest run recorded, and compares each response with what
the case declares now. Keys the new code reads that no run recorded are read from `current`. A step or
iteration that the new code would finish passes its result to its parent's next dry invocation, so work
the parent does after it (a refund after an approval leaves) is counted too. Nothing is written.

    plan = await plan_rollout(conn, endpoint, "refund", "v2")
    print(plan)
    await apply_rollout(conn, endpoint, "refund", "v2")  # RolloutRefused when it would undo committed work
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import psycopg

from mz_agents.protocol import PROTOCOL_VERSION, InvokeRequest, InvokeResponse, Snapshot, verify_invoke, wire
from mz_agents.protocol.keys import child_result_key, input_key, version_key
from mz_agents.protocol.models import RUN_STEP, Manifest
from mz_agents.runtime.db import READ_AT_SQL, logical_now
from mz_agents.runtime.endpoints import EndpointClient

MAX_ROUNDS = 16  # `needs` rounds of one dry invocation.
MAX_PASSES = 8  # Dry invocations of one case, each with the results of the steps it awaits that would finish.
MAX_DEPTH = 16  # Nesting of steps and iterations under a root case.
UNREAD = object()  # A case input `diff` reads from `current`, as the case's first run would.


class RolloutRefused(Exception):
    """`apply` would undo committed work. `plan` says which. Pass `force=True` to apply anyway."""

    def __init__(self, plan: RolloutPlan) -> None:
        super().__init__(f"rolling {plan.workflow} out to {plan.to} undoes {plan.committed_effects_undone} and "
                         f"revisits {plan.committed_effects_revisited} committed effects; pass force=True to "
                         f"apply it anyway\n{plan}")
        self.plan = plan


@dataclass
class CaseDiff:
    """What the new code changes for one open root case, the steps and iterations under it included,
    compared with what each case's latest run declares. Declarations a latest run that waits holds from
    earlier runs are not compared: the case drops them when it completes, on either version.

    Effects and requests are listed by effect ID and fingerprint. `effects_declared` are effects the case
    does not declare now and that never passed the gate, such as the next issue of an effect undone in a
    step that runs again. `effects_withdrawn` are those it declares and the new code does not.
    `committed_effects_undone` are the withdrawn effects that are confirmed and whose action declares
    `undo=`, which an `undo:<action>` case would compensate, and `committed_effects_revisited` the confirmed
    ones without an undo that the workflow's `@wf.revisit` handler would receive. `children_started` and
    `children_withdrawn` name the child cases, by `<workflow>/<case>`, the new code declares that the
    case does not, and the other way round. `conflicts` are declared
    effects whose business key another effect holds. `sealed_steps_kept` are the finished steps and
    iterations the new code reaches again, which keep their result. `failed` names each case that the new
    code fails, with its error."""

    workflow: str
    case_id: str
    changed: bool = False
    requests_withdrawn: list[str] = field(default_factory=list)
    requests_asked: list[str] = field(default_factory=list)
    effects_declared: list[str] = field(default_factory=list)
    effects_withdrawn: list[str] = field(default_factory=list)
    committed_effects_undone: list[str] = field(default_factory=list)
    committed_effects_revisited: list[str] = field(default_factory=list)
    model_calls_reasked: list[str] = field(default_factory=list)
    conflicts: list[str] = field(default_factory=list)
    sealed_steps_kept: list[str] = field(default_factory=list)
    children_started: list[str] = field(default_factory=list)
    children_withdrawn: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)


@dataclass
class RolloutPlan:
    """The preview of moving `workflow`'s open cases to code version `to`. `open_cases` counts the open cases
    the rollout moves, and `unchanged` those whose new code declares and asks exactly what they do now.
    The other counts sum the lists of `cases` (see CaseDiff). `apply` refuses a rollout whose
    `committed_effects_undone` or `committed_effects_revisited` is above zero."""

    workflow: str
    to: str
    open_cases: int = 0
    unchanged: int = 0
    requests_withdrawn: int = 0
    requests_asked: int = 0
    effects_declared: int = 0
    model_calls_reasked: int = 0
    committed_effects_undone: int = 0
    committed_effects_revisited: int = 0
    conflicts: int = 0
    sealed_steps_kept: int = 0
    failed: int = 0
    cases: list[CaseDiff] = field(default_factory=list)

    def __str__(self) -> str:
        lines = [f"rollout {self.workflow} -> {self.to}: {self.open_cases} open cases move"]
        for n, what in ((self.unchanged, "unchanged"),
                        (self.requests_withdrawn, "requests withdrawn"),
                        (self.requests_asked, "requests asked"),
                        (self.effects_declared, "effects declared"),
                        (self.model_calls_reasked, "model calls asked again"),
                        (self.committed_effects_undone, "committed effects undone"),
                        (self.committed_effects_revisited, "committed effects sent to revisit"),
                        (self.conflicts, "conflicts"),
                        (self.sealed_steps_kept, "finished steps kept"),
                        (self.failed, "cases the new code fails")):
            lines.append(f"{n:8d}  {what}")
        return "\n".join(lines)

    @property
    def refused(self) -> bool:
        return self.committed_effects_undone > 0 or self.committed_effects_revisited > 0

    def _add(self, d: CaseDiff) -> None:
        self.cases.append(d)
        self.open_cases += 1
        self.unchanged += not d.changed
        self.requests_withdrawn += len(d.requests_withdrawn)
        self.requests_asked += len(d.requests_asked)
        self.effects_declared += len(d.effects_declared)
        self.model_calls_reasked += len(d.model_calls_reasked)
        self.committed_effects_undone += len(d.committed_effects_undone)
        self.committed_effects_revisited += len(d.committed_effects_revisited)
        self.conflicts += len(d.conflicts)
        self.sealed_steps_kept += len(d.sealed_steps_kept)
        self.failed += bool(d.failed)


@dataclass
class _Cell:
    """A case as it stands: the reads of its latest run and what it declares."""

    run_id: str | None = None
    read_at: int | None = None
    values: dict[str, Any] = field(default_factory=dict)
    absent: set[str] = field(default_factory=set)
    awaited: set[str] = field(default_factory=set)  # Fingerprints of the calls and requests the run awaits.
    effects: set[str] = field(default_factory=set)
    children: set[tuple[str, str]] = field(default_factory=set)
    timers: dict[str, int] = field(default_factory=dict)


Case = tuple[str, str]


class _Planner:
    def __init__(self, conn: psycopg.AsyncConnection, endpoint: EndpointClient, workflow: str, to: str,
                 models: Mapping[str, str] | None) -> None:
        self.conn, self.endpoint, self.workflow, self.to = conn, endpoint, workflow, to
        self.manifest: Manifest = endpoint.manifest  # type: ignore[assignment]
        self.family = [workflow, *(w.name for w in self.manifest.workflows
                                   if w.derived is not None and w.derived.workflow == workflow)]
        self.models = dict(models) if models is not None else None
        self.cells: dict[Case, _Cell] = {}
        self.sealed: set[Case] = set()
        self.voided: set[Case] = set()
        self.kinds: dict[str, str] = {}

    async def rows(self, sql: str, params: list[Any]) -> list[tuple]:
        cur = await self.conn.execute(sql, params)
        return await cur.fetchall()

    async def load(self) -> None:
        """Reads the latest runs, reads, declarations, seals and requests of the workflow's cases and of the
        workflows derived from it, in one read transaction, so a run recorded meanwhile is seen whole or not
        at all."""
        async with self.conn.transaction():
            await self._load()

    async def _load(self) -> None:
        fam = self.family
        if self.models is None:
            self.models = dict(await self.rows(
                "SELECT DISTINCT ON (request ->> 'model') request ->> 'model', request ->> 'model_version' "
                "FROM requests WHERE kind = 'model' ORDER BY request ->> 'model', at DESC", []))
        for wf, case, run_id, read_at in await self.rows(
                "SELECT workflow, case_id, run_id, read_at::text FROM latest WHERE workflow = ANY(%s::text[])", [fam]):
            self.cells[(wf, case)] = _Cell(run_id=run_id, read_at=int(read_at))
        for wf, case, key, val, ref in await self.rows(
                "SELECT l.workflow, l.case_id, i.key, i.val::text, i.ref FROM latest l JOIN intents i USING (run_id) "
                "WHERE i.kind = 'read' AND l.workflow = ANY(%s::text[])", [fam]):
            cell = self.cells.setdefault((wf, case), _Cell())
            for k in (key, ref or ""):  # A race reads its call's result through `ref`.
                if k.startswith("result:") and not k.startswith("result:case:"):
                    cell.awaited.add(k.removeprefix("result:"))
            if val is None:
                cell.absent.add(key)
            else:
                cell.values[key] = wire.loads(val)
        # Held declarations are left out: the case's latest run already omits them, whatever version runs.
        for wf, case, kind, ref, val in await self.rows(
                "SELECT workflow, case_id, kind, ref, val::text FROM owned WHERE workflow = ANY(%s::text[]) "
                "AND NOT held", [fam]):
            cell = self.cells.setdefault((wf, case), _Cell())
            if kind == "effect":
                cell.effects.add(ref)
            else:
                v = wire.loads(val)
                cell.children.add((v["workflow"], v["case_id"]))
        for wf, case, scope, fire_at in await self.rows(
                "SELECT workflow, case_id, scope, fire_at::text FROM seal_state WHERE workflow = ANY(%s::text[]) "
                "AND state = 'sealed'", [fam]):
            if scope == "step":
                self.sealed.add((wf, case))
            elif scope.startswith("timer:") and (wf, case) in self.cells:
                self.cells[(wf, case)].timers[scope.removeprefix("timer:")] = int(fire_at)
        self.voided = {(wf, case) for wf, case in await self.rows(
            "SELECT workflow, case_id FROM voided WHERE workflow = ANY(%s::text[])", [fam])}
        self.kinds = dict(await self.rows(
            "SELECT DISTINCT fingerprint, kind FROM requests WHERE workflow = ANY(%s::text[])", [fam]))
        self.undo_actions = {a for (a,) in await self.rows("SELECT action FROM undo_actions", [])}
        self.revisited = bool(await self.rows(
            "SELECT 1 FROM revisit_handlers WHERE workflow = %s", [self.workflow]))
        self.now = int((await self.rows(READ_AT_SQL, []))[0][0])

    async def current(self, keys: list[str]) -> dict[str, Any]:
        if not keys:
            return {}
        return {k: wire.loads(v) for k, v in await self.rows(
            "SELECT key, val::text FROM current WHERE key = ANY(%s::text[])", [keys]) if v is not None}

    async def invoke(self, wf: str, case_id: str, values: dict[str, Any], absent: set[str], read_at: int,
                     timers: dict[str, int]) -> InvokeResponse:
        """One dry invocation, fetching from `current` the keys the new code asks for that `values` lacks."""
        values, absent = dict(values), set(absent)
        invocation = str(uuid.uuid4())
        for rnd in range(1, MAX_ROUNDS + 1):
            req = InvokeRequest(protocol=PROTOCOL_VERSION, invocation_id=invocation, round=rnd,
                                code_version=self.to, workflow=wf, case_id=case_id, step=RUN_STEP,
                                reason="rollout plan", read_at=read_at,
                                snapshot=Snapshot(values=values, absent=sorted(absent)), timers=timers,
                                models=self.models or {})
            res = await self.endpoint.invoke(req)
            if res.status != "needs":
                problems = verify_invoke(self.manifest, req, res)
                if problems:
                    raise ValueError(f"{wf}/{case_id}: the {self.to} endpoint answered wrongly: {problems}")
                return res
            missing = [k for k in res.missing if k not in values and k not in absent]
            found = await self.current(missing)
            values.update(found)
            absent.update(k for k in missing if k not in found)
        raise RuntimeError(f"{wf}/{case_id}: read more than {MAX_ROUNDS} rounds of keys")

    async def diff(self, wf: str, case_id: str, inp: Any, d: CaseDiff, depth: int = 0) -> InvokeResponse | None:
        """Dry-runs one case and the steps and iterations it declares, adding what changes to `d`. `inp` is
        the input its parent declares, or UNREAD for a root case. Returns the case's last dry response."""
        if depth > MAX_DEPTH:
            raise RuntimeError(f"{wf}/{case_id}: steps nested more than {MAX_DEPTH} deep")
        cell = self.cells.get((wf, case_id), _Cell())
        values, absent = dict(cell.values), set(cell.absent)
        if cell.run_id is None and inp is not UNREAD:
            values[input_key(wf, case_id)] = inp
        vkey = version_key(wf, case_id)
        absent.discard(vkey)
        values[vkey] = self.to
        read_at = cell.read_at if cell.read_at is not None else self.now
        done: set[Case] = set()
        res: InvokeResponse | None = None
        for _ in range(MAX_PASSES):
            res = await self.invoke(wf, case_id, values, absent, read_at, cell.timers)
            if res.status == "failed":
                d.failed[f"{wf}/{case_id}"] = res.error.message if res.error else ""
                d.changed = True
                return res
            again = False
            for c in res.children:
                child = (c.workflow, c.case_id)
                if child in done or c.workflow not in self.family:
                    continue
                done.add(child)
                if child in self.voided:
                    continue  # It never runs again: the parent also declares the step's next case, diffed below.
                if child in self.sealed:
                    if child not in cell.children:
                        d.changed = True
                    d.sealed_steps_kept.append(f"{c.workflow}/{c.case_id}")
                    continue
                sub = await self.diff(c.workflow, c.case_id, c.input, d, depth + 1)
                if sub is not None and sub.status == "done" and sub.finished:
                    # The step would finish: its parent's next run reads its result.
                    key = child_result_key(c.workflow, c.case_id)
                    values[key] = {"status": "done", "output": sub.output, "error": None, "input": c.input}
                    absent.discard(key)
                    again = True
            if not again:
                break
        assert res is not None
        await self.compare(wf, case_id, cell, res, d)
        return res

    async def compare(self, wf: str, case_id: str, cell: _Cell, res: InvokeResponse, d: CaseDiff) -> None:
        new_effects = {e.effect_id: e for e in res.effects}
        new_children = {(c.workflow, c.case_id) for c in res.children}
        declared = [e for e in new_effects if e not in cell.effects]
        if declared:  # An effect already past the gate is not new work.
            known = {e for (e,) in await self.rows(
                "SELECT effect_id FROM effect_state WHERE effect_id = ANY(%s::text[]) AND state <> 'released'",
                [declared])}
            declared = [e for e in declared if e not in known]
        withdrawn = sorted(cell.effects - set(new_effects))
        gone_children = sorted(cell.children - new_children)

        asked_before = {fp for fp in cell.awaited if self.kinds.get(fp) == "person"}
        asking = {a.fingerprint for a in res.approvals}
        d.requests_withdrawn += sorted(asked_before - asking)
        d.requests_asked += sorted(asking - asked_before)
        d.model_calls_reasked += sorted(c.fingerprint for c in res.calls
                                        if c.kind == "model" and c.fingerprint not in self.kinds)
        d.effects_declared += declared
        d.effects_withdrawn += withdrawn
        if declared:
            held = await self.rows(
                "SELECT action, key, effect_id FROM key_holders WHERE action = ANY(%s::text[]) "
                "AND key = ANY(%s::text[])",
                [[new_effects[e].action for e in declared], [new_effects[e].key for e in declared]])
            holders = {(a, k): e for a, k, e in held}
            d.conflicts += [e for e in declared
                            if holders.get((new_effects[e].action, new_effects[e].key), e) != e]
        d.children_started += sorted(f"{w}/{c}" for w, c in new_children - cell.children)
        d.children_withdrawn += [f"{w}/{c}" for w, c in gone_children]
        await self.committed(wf, case_id, withdrawn, gone_children, d)
        if declared or withdrawn or gone_children or new_children - cell.children or asked_before != asking \
                or any(c.fingerprint not in self.kinds for c in res.calls):
            d.changed = True

    async def committed(self, wf: str, case_id: str, withdrawn: list[str], gone: list[Case], d: CaseDiff) -> None:
        """Adds the confirmed effects the case would orphan: those it withdraws, and those of the children it
        withdraws and every case under them, unless a live case outside them still declares them. Counts
        omissions by a run that waits as well as by one that completes, since a waiting run only holds
        what it omits until it completes."""
        removed: set[Case] = set(gone)
        if gone:
            for w, c, aw, ac in await self.rows(
                    "SELECT workflow, case_id, anc_workflow, anc_case FROM ancestors WHERE anc_case = ANY(%s::text[])",
                    [[g[1] for g in gone]]):
                if (aw, ac) in gone:
                    removed.add((w, c))
        candidates = set(withdrawn)
        if removed:
            for ref, w, c in await self.rows(
                    "SELECT ref, workflow, case_id FROM owned WHERE kind = 'effect' AND case_id = ANY(%s::text[])",
                    [[r[1] for r in removed]]):
                if (w, c) in removed:
                    candidates.add(ref)
        if not candidates:
            return
        owners: dict[str, set[Case]] = {}
        for ref, w, c in await self.rows(
                "SELECT ref, workflow, case_id FROM owned WHERE kind = 'effect' AND ref = ANY(%s::text[])",
                [sorted(candidates)]):
            owners.setdefault(ref, set()).add((w, c))
        for ref, action in await self.rows(
                "SELECT effect_id, action FROM effect_state WHERE effect_id = ANY(%s::text[]) "
                "AND state = 'confirmed' AND compensates IS NULL ORDER BY effect_id", [sorted(candidates)]):
            others = owners.get(ref, set()) - removed - {(wf, case_id)}
            if others:
                continue
            if action in self.undo_actions:
                d.committed_effects_undone.append(ref)
            elif self.revisited:
                d.committed_effects_revisited.append(ref)


async def _moving(conn: psycopg.AsyncConnection, workflow: str, to: str, canary_percent: int,
                  drain: bool) -> list[str]:
    """The open root cases the proposed rollout row assigns `to` and that do not run it now."""
    cur = await conn.execute(
        "SELECT c.case_id, a.version, crc32(c.case_id) %% 100, l.code_version FROM cases c "
        "LEFT JOIN assigned_version a ON a.workflow = c.workflow AND a.case_id = c.case_id "
        "LEFT JOIN (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, code_version FROM latest "
        "           WHERE workflow = %s ORDER BY workflow, case_id, at DESC) l "
        "  ON l.workflow = c.workflow AND l.case_id = c.case_id "
        "WHERE c.workflow = %s AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = c.workflow "
        "AND f.case_id = c.case_id) ORDER BY c.case_id", [workflow, workflow])
    out = []
    for case_id, version, bucket, ran in await cur.fetchall():
        if drain and ran is not None:
            continue
        if canary_percent and bucket >= canary_percent:
            continue
        if version != to:
            out.append(case_id)
    return out


async def _ready(endpoint: EndpointClient, workflow: str, to: str) -> None:
    manifest = endpoint.manifest or await endpoint.load_manifest()
    if manifest.code_version != to:
        raise ValueError(f"the endpoint at {endpoint.url} serves {manifest.code_version}, not {to}")
    if manifest.workflow(workflow) is None:
        raise ValueError(f"the endpoint at {endpoint.url} does not serve {workflow}")


async def plan_rollout(conn: psycopg.AsyncConnection, endpoint: EndpointClient | None, workflow: str, to: str, *,
                       canary_percent: int = 0, drain: bool = False,
                       models: Mapping[str, str] | None = None) -> RolloutPlan:
    """Previews moving `workflow`'s open cases to `to`, served by `endpoint`, without writing anything.
    `canary_percent` and `drain` are those of the rollout row the plan previews. `models` maps each model
    alias to the version the runtime runs, by default the version of each alias's newest recorded call.

    Raises ValueError when `endpoint` does not serve `workflow` at `to`, or is None while some case would
    move, and lets endpoint and database errors propagate."""
    _check_percent(canary_percent)
    plan = RolloutPlan(workflow=workflow, to=to)
    roots = await _moving(conn, workflow, to, canary_percent, drain)
    if not roots:
        return plan
    if endpoint is None:
        raise ValueError(f"{len(roots)} open cases of {workflow} move to {to}: pass the endpoint serving {to} "
                         f"to preview them, or force=True")
    await _ready(endpoint, workflow, to)
    planner = _Planner(conn, endpoint, workflow, to, models)
    await planner.load()
    for case_id in roots:
        d = CaseDiff(workflow=workflow, case_id=case_id)
        await planner.diff(workflow, case_id, UNREAD, d)
        plan._add(d)
    return plan


async def apply_rollout(conn: psycopg.AsyncConnection, endpoint: EndpointClient | None, workflow: str, to: str, *,
                        canary_percent: int = 0, drain: bool = False, force: bool = False,
                        models: Mapping[str, str] | None = None) -> RolloutPlan | None:
    """Writes the rollout row that moves `workflow` to `to`: every case, or with `canary_percent` that
    percent of cases chosen by case ID while the rest keep the current live version. With `drain`, cases
    that have run keep the version they ran.

    Unless `force`, first plans the rollout (see plan_rollout) and raises RolloutRefused, writing nothing,
    when it would undo or revisit committed effects. Returns the plan it checked, or None when forced."""
    _check_percent(canary_percent)
    plan = None
    if not force:
        plan = await plan_rollout(conn, endpoint, workflow, to, canary_percent=canary_percent, drain=drain,
                                  models=models)
        if plan.refused:
            raise RolloutRefused(plan)
    live, canary = to, None
    if canary_percent:
        cur = await conn.execute("SELECT live FROM rollouts WHERE workflow = %s", [workflow])
        row = await cur.fetchone()
        if row is None:
            raise ValueError(f"{workflow} has no live version for a canary to run beside")
        live, canary = row[0], to
    at = str(await logical_now(conn))
    await conn.execute("INSERT INTO rollout (workflow, live, canary, canary_percent, drain, at) "
                       "VALUES (%s, %s, %s, %s, %s, %s::text::mz_timestamp)",
                       [workflow, live, canary, canary_percent, drain, at])
    return plan


def _check_percent(p: int) -> None:
    if not 0 <= p <= 100:
        raise ValueError(f"canary_percent must be between 0 and 100, not {p}")
