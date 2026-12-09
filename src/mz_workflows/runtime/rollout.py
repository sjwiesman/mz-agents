"""Previewing and applying a rollout: which open cases a new code version would change, and how.

A plan runs the new version's code, in the planning process, for each open case the rollout would move,
with the reads that case's latest run recorded, and compares the response with what the case declares now.
The code is the `Endpoint` the planner imported, served by a worker over an in-memory session, and its
manifest must be the one deployed for the version, build included. Keys the new code
reads that no run recorded are fetched from `current`. Steps and iterations run inline in the dry invocation:
one whose scope is sealed answers from its seal, and keeps what it declared, while the new code reaches
it. Any other runs on the new code, so work after it (a refund after an approval leaves) is counted too.
Nothing is written.

    plan = await plan_rollout(conn, v2.endpoint, "refund", "v2")
    print(plan)
    await apply_rollout(conn, v2.endpoint, "refund", "v2")  # RolloutRefused when it would undo confirmed work
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any, Literal, LiteralString, overload

import psycopg

from mz_workflows.protocol import InvokeResponse, manifest_hash, verify_invoke, wire
from mz_workflows.protocol.keys import loop_of, parse_key, sealed_key, version_key
from mz_workflows.protocol.v2.codec import SentInvoke
from mz_workflows.runtime.db import READ_AT_SQL, logical_now
from mz_workflows.runtime.dispatch import Dispatcher, Fetch, Kind, Restart, serve_invocation
from mz_workflows.runtime.invoker import current_text
from mz_workflows.runtime.local import Link, link
from mz_workflows.sdk.endpoint import Endpoint

MAX_FETCHES = 16  # Fetches one dry invocation may make.
SEALS = ("sealed:", "checkpoint:")  # Keys a dry invocation reads as they stand, not as the latest run read them.


class RolloutRefused(Exception):
    """`apply` would undo confirmed work. `plan` says which. Pass `force=True` to apply anyway."""

    def __init__(self, plan: RolloutPlan) -> None:
        super().__init__(
            f"rolling {plan.workflow} out to {plan.to} undoes {plan.confirmed_effects_undone} confirmed "
            f"effects; pass force=True to apply it anyway\n{plan}"
        )
        self.plan = plan


@dataclass
class CaseDiff:
    """What the new code changes for one open case, its steps and iterations included, compared with what
    the case declares now. Declarations a latest run that waits holds from earlier runs are not compared:
    the case drops them when it completes, on either version.

    Effects and requests are listed by effect ID and fingerprint. `effects_declared` are effects the case
    does not declare now and that never passed the gate, such as the next issue of an effect undone in a
    step that runs again. `effects_withdrawn` are those it declares and the new code does not, those of
    sealed steps and iterations the new code no longer reaches included.
    `confirmed_effects_undone` are the withdrawn effects that are confirmed and whose action declares
    `undo=` and that are not committed, which an `undo:<action>` case would compensate. `children_started` and
    `children_withdrawn` name the child cases, by `<workflow>/<case>`, the new code declares that the
    case does not, and the other way round. `conflicts` are declared effects whose business key another
    effect holds. `calls_reasked` are observations, by fingerprint, the new code makes that the case has not
    made, each of which runs its observable. `sealed_steps_kept` are the sealed steps and
    iterations the new code reaches, as `<workflow>/<case>/<scope>`, which keep their result. `failed` names
    each case that the new code fails, with its error."""

    workflow: str
    case_id: str
    changed: bool = False
    requests_withdrawn: list[str] = field(default_factory=list)
    requests_asked: list[str] = field(default_factory=list)
    effects_declared: list[str] = field(default_factory=list)
    effects_withdrawn: list[str] = field(default_factory=list)
    confirmed_effects_undone: list[str] = field(default_factory=list)
    calls_reasked: list[str] = field(default_factory=list)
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
    `confirmed_effects_undone` is above zero."""

    workflow: str
    to: str
    open_cases: int = 0
    unchanged: int = 0
    requests_withdrawn: int = 0
    requests_asked: int = 0
    effects_declared: int = 0
    calls_reasked: int = 0
    confirmed_effects_undone: int = 0
    conflicts: int = 0
    sealed_steps_kept: int = 0
    failed: int = 0
    cases: list[CaseDiff] = field(default_factory=list)

    def __str__(self) -> str:
        lines = [f"rollout {self.workflow} -> {self.to}: {self.open_cases} open cases move"]
        for n, what in (
            (self.unchanged, "unchanged"),
            (self.requests_withdrawn, "requests withdrawn"),
            (self.requests_asked, "requests asked"),
            (self.effects_declared, "effects declared"),
            (self.calls_reasked, "observations asked again"),
            (self.confirmed_effects_undone, "confirmed effects undone"),
            (self.conflicts, "conflicts"),
            (self.sealed_steps_kept, "finished steps kept"),
            (self.failed, "cases the new code fails"),
        ):
            lines.append(f"{n:8d}  {what}")
        return "\n".join(lines)

    @property
    def refused(self) -> bool:
        return self.confirmed_effects_undone > 0

    def _add(self, d: CaseDiff) -> None:
        self.cases.append(d)
        self.open_cases += 1
        self.unchanged += not d.changed
        self.requests_withdrawn += len(d.requests_withdrawn)
        self.requests_asked += len(d.requests_asked)
        self.effects_declared += len(d.effects_declared)
        self.calls_reasked += len(d.calls_reasked)
        self.confirmed_effects_undone += len(d.confirmed_effects_undone)
        self.conflicts += len(d.conflicts)
        self.sealed_steps_kept += len(d.sealed_steps_kept)
        self.failed += bool(d.failed)


@dataclass
class _Cell:
    """A case as it stands: the reads of its latest run and what it declares. A declaration that a sealed
    step or iteration made maps to the scope the case reaches it through, the others to None."""

    run_id: str | None = None
    read_at: int | None = None
    values: dict[str, str] = field(default_factory=dict)  # The JSON text of each present read.
    absent: set[str] = field(default_factory=set)
    awaited: set[str] = field(default_factory=set)  # Fingerprints of the calls and requests the run awaits.
    effects: dict[str, str | None] = field(default_factory=dict)
    children: dict[tuple[str, str], str | None] = field(default_factory=dict)
    reached: set[str] = field(default_factory=set)  # The sealed steps and iterations the case reaches.
    timers: dict[str, int] = field(default_factory=dict)


Case = tuple[str, str]


class _Session:
    """A worker serving `endpoint` in this process, reached over an in-memory session."""

    def __init__(self, endpoint: Endpoint) -> None:
        self.endpoint = endpoint
        self.manifest = endpoint.manifest()
        self.dispatcher = Dispatcher(lambda digest: endpoint.code_version)
        self.link: Link | None = None

    async def __aenter__(self) -> _Session:
        self.link = await link(self.dispatcher, self.endpoint, name="rollout-plan")
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self.link is not None:
            self.link.kill()
            await self.link.closed()

    async def invoke(self, sending: SentInvoke, fetch: Fetch) -> tuple[SentInvoke, InvokeResponse]:
        """Runs one invocation on the planning worker, with `fetch` as the read of the keys it asks for.
        Returns it as sent, with what was fetched, and its answer. Raises RuntimeError when it fetches more
        than `MAX_FETCHES` times."""
        lease = self.dispatcher.try_lease(self.endpoint.code_version, Kind.INVOKE)
        if lease is None:
            raise RuntimeError("the planning worker is not connected")
        try:
            return await serve_invocation(lease, sending, fetch, max_fetches=MAX_FETCHES)
        except Restart as e:
            await e.given_up()
            what = f"{sending.workflow}/{sending.case_id}"
            raise RuntimeError(f"{what}: fetched keys more than {MAX_FETCHES} times") from None
        finally:
            lease.release()


class _Planner:
    def __init__(
        self,
        conn: psycopg.AsyncConnection,
        endpoint: _Session,
        workflow: str,
        to: str,
    ) -> None:
        self.conn, self.endpoint, self.workflow, self.to = conn, endpoint, workflow, to
        self.manifest = endpoint.manifest
        self.cells: dict[str, _Cell] = {}
        self.kinds: dict[str, str] = {}

    async def rows(self, sql: LiteralString, params: list[Any]) -> list[tuple]:
        cur = await self.conn.execute(sql, params)
        return await cur.fetchall()

    async def load(self) -> None:
        """Reads the latest runs, reads, declarations, timers and requests of the workflow's cases in one
        read transaction, so a run recorded meanwhile is seen whole or not at all."""
        async with self.conn.transaction():
            await self._load()

    async def _load(self) -> None:
        wf = self.workflow
        for case, run_id, read_at in await self.rows(
            "SELECT case_id, run_id, read_at::text FROM latest WHERE workflow = %s", [wf]
        ):
            self.cells[case] = _Cell(run_id=run_id, read_at=int(read_at))
        for case, key, val, ref in await self.rows(
            "SELECT l.case_id, i.key, i.val::text, i.ref FROM latest l JOIN intents i USING (run_id) "
            "WHERE i.kind = 'read' AND l.workflow = %s",
            [wf],
        ):
            cell = self.cells.setdefault(case, _Cell())
            for k in (key, ref or ""):  # A race reads its call's result through `ref`.
                if k.startswith("result:") and not k.startswith("result:case:"):
                    cell.awaited.add(k.removeprefix("result:"))
            if val is None:
                cell.absent.add(key)
            else:
                cell.values[key] = val
        # Held declarations are left out: the case's latest run already omits them, whatever version runs.
        for case, kind, ref, val, via in await self.rows(
            "SELECT case_id, kind, ref, val::text, via FROM owned WHERE workflow = %s AND NOT held", [wf]
        ):
            cell = self.cells.setdefault(case, _Cell())
            if kind == "effect":
                cell.effects[ref] = via
            else:
                v = wire.loads(val)
                cell.children[(v["workflow"], v["case_id"])] = via
        for case, scope in await self.rows("SELECT case_id, scope FROM reached WHERE workflow = %s AND NOT held", [wf]):
            self.cells.setdefault(case, _Cell()).reached.add(scope)
        for case, scope, fire_at in await self.rows(
            "SELECT case_id, scope, fire_at::text FROM seal_state WHERE workflow = %s AND state = 'sealed' "
            "AND scope LIKE 'timer:%%'",
            [wf],
        ):
            if case in self.cells:
                self.cells[case].timers[scope.removeprefix("timer:")] = int(fire_at)
        self.kinds = dict(await self.rows("SELECT DISTINCT fingerprint, kind FROM requests WHERE workflow = %s", [wf]))
        self.undo_actions = {a for (a,) in await self.rows("SELECT action FROM undo_actions", [])}
        self.now = int((await self.rows(READ_AT_SQL, []))[0][0])

    async def current(self, keys: list[str]) -> dict[str, str]:
        """The JSON text of the keys of `keys` that `current` holds."""
        return await current_text(self.conn, keys) if keys else {}

    async def diff(self, case_id: str, d: CaseDiff) -> None:
        """Dry-runs one case on the new code, fetching from `current` the keys it asks for that its latest
        run did not read, and adds what changes to `d`."""
        wf = self.workflow
        cell = self.cells.get(case_id, _Cell())
        # A seal or checkpoint is read as it stands: a scope sealed since the latest run ran answers from its seal.
        values = {k: v for k, v in cell.values.items() if not k.startswith(SEALS)}
        absent = {k for k in cell.absent if not k.startswith(SEALS)}
        vkey = version_key(wf, case_id)
        absent.discard(vkey)
        values[vkey] = wire.dumps(self.to)
        read_at = cell.read_at if cell.read_at is not None else self.now
        req, res = await self.endpoint.invoke(
            SentInvoke(
                invocation_id=str(uuid.uuid4()),
                code_version=self.to,
                workflow=wf,
                case_id=case_id,
                reason="rollout plan",
                read_at=read_at,
                values=values,
                absent=frozenset(absent),
                timers=cell.timers,
            ),
            self.current,
        )
        problems = verify_invoke(self.manifest, req, res)
        if problems:
            raise ValueError(f"{wf}/{case_id}: the {self.to} code answered wrongly: {problems}")
        if res.status == "failed":
            d.failed[f"{wf}/{case_id}"] = res.error.message if res.error else ""
            d.changed = True
            return
        # The sealed scopes the new code reaches, and those the case reaches now.
        reaches = set()
        for r in res.reads:
            if r.key not in req.values or not _done(wire.loads(req.values[r.key])):
                continue
            if r.key.startswith("checkpoint:"):  # Every iteration of the loop that the case reaches.
                loop = parse_key(r.key).components[2]
                reaches |= {
                    sealed_key(wf, case_id, scope)
                    for scope in cell.reached
                    if (it := loop_of(scope)) is not None and it[0] == loop
                }
            else:
                reaches.add(r.key)
        before = {sealed_key(wf, case_id, scope) for scope in cell.reached}
        for k in sorted(reaches):
            d.sealed_steps_kept.append(f"{wf}/{case_id}/{parse_key(k).components[2]}")
        if reaches - before:
            d.changed = True
        await self.compare(case_id, cell, res, d, lambda via: sealed_key(wf, case_id, via) in reaches)

    async def compare(self, case_id: str, cell: _Cell, res: InvokeResponse, d: CaseDiff, kept: Any) -> None:
        """Adds to `d` what `res` declares and asks that the case does not, and the other way round.
        `kept(via)` says whether the new code still reaches the sealed scope `via`."""
        new_effects = {e.effect_id: e for e in res.effects}
        new_children = {(c.workflow, c.case_id) for c in res.children}
        declared = [e for e in new_effects if e not in cell.effects]
        if declared:  # An effect already past the gate is not new work.
            known = {
                e
                for (e,) in await self.rows(
                    "SELECT effect_id FROM effect_state WHERE effect_id = ANY(%s::text[]) AND state <> 'released'",
                    [declared],
                )
            }
            declared = [e for e in declared if e not in known]
        withdrawn = sorted(
            e for e, via in cell.effects.items() if e not in new_effects and not (via is not None and kept(via))
        )
        gone_children = sorted(
            c for c, via in cell.children.items() if c not in new_children and not (via is not None and kept(via))
        )

        asked_before = {fp for fp in cell.awaited if self.kinds.get(fp) == "person"}
        asking = {a.fingerprint for a in res.approvals}
        d.requests_withdrawn += sorted(asked_before - asking)
        d.requests_asked += sorted(asking - asked_before)
        d.calls_reasked += sorted(c.fingerprint for c in res.calls if c.fingerprint not in self.kinds)
        d.effects_declared += declared
        d.effects_withdrawn += withdrawn
        if declared:
            held = await self.rows(
                "SELECT action, key, effect_id FROM key_holders WHERE action = ANY(%s::text[]) "
                "AND key = ANY(%s::text[])",
                [[new_effects[e].action for e in declared], [new_effects[e].key for e in declared]],
            )
            holders = {(a, k): e for a, k, e in held}
            d.conflicts += [e for e in declared if holders.get((new_effects[e].action, new_effects[e].key), e) != e]
        started = new_children - set(cell.children)
        d.children_started += sorted(f"{w}/{c}" for w, c in started)
        d.children_withdrawn += [f"{w}/{c}" for w, c in gone_children]
        await self.confirmed(case_id, withdrawn, gone_children, d)
        if (
            declared
            or withdrawn
            or gone_children
            or started
            or asked_before != asking
            or any(c.fingerprint not in self.kinds for c in res.calls)
        ):
            d.changed = True

    async def confirmed(self, case_id: str, withdrawn: list[str], gone: list[Case], d: CaseDiff) -> None:
        """Adds the confirmed effects the case would orphan: those it withdraws, and those of the children it
        withdraws and every case under them, unless a live case outside them still declares them. Counts
        omissions by a run that waits as well as by one that completes: a timed wait decides at once, and
        any other waiting run only holds what it omits until it completes."""
        removed: set[Case] = set(gone)
        if gone:
            for w, c, aw, ac in await self.rows(
                "SELECT workflow, case_id, anc_workflow, anc_case FROM ancestors WHERE anc_case = ANY(%s::text[])",
                [[g[1] for g in gone]],
            ):
                if (aw, ac) in gone:
                    removed.add((w, c))
        candidates = set(withdrawn)
        if removed:
            for ref, w, c in await self.rows(
                "SELECT ref, workflow, case_id FROM owned WHERE kind = 'effect' AND case_id = ANY(%s::text[])",
                [[r[1] for r in removed]],
            ):
                if (w, c) in removed:
                    candidates.add(ref)
        if not candidates:
            return
        owners: dict[str, set[Case]] = {}
        for ref, w, c in await self.rows(
            "SELECT ref, workflow, case_id FROM owned WHERE kind = 'effect' AND ref = ANY(%s::text[])",
            [sorted(candidates)],
        ):
            owners.setdefault(ref, set()).add((w, c))
        for ref, action in await self.rows(
            "SELECT effect_id, action FROM effect_state WHERE effect_id = ANY(%s::text[]) "
            "AND state = 'confirmed' AND compensates IS NULL "
            "AND effect_id NOT IN (SELECT effect_id FROM committed) ORDER BY effect_id",
            [sorted(candidates)],
        ):
            others = owners.get(ref, set()) - removed - {(self.workflow, case_id)}
            if others:
                continue
            if action in self.undo_actions:
                d.confirmed_effects_undone.append(ref)


def _done(value: Any) -> bool:
    """Whether a `sealed:` or `checkpoint:` value is a seal the scope's result is taken from."""
    return isinstance(value, dict) and value.get("status") == "done"


async def _moving(conn: psycopg.AsyncConnection, workflow: str, to: str, canary_percent: int, drain: bool) -> list[str]:
    """The open cases the proposed rollout row assigns `to` and that do not run it now."""
    cur = await conn.execute(
        "SELECT c.case_id, a.version, crc32(c.case_id) %% 100, l.code_version FROM cases c "
        "LEFT JOIN assigned_version a ON a.workflow = c.workflow AND a.case_id = c.case_id "
        "LEFT JOIN (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, code_version FROM latest "
        "           WHERE workflow = %s ORDER BY workflow, case_id, at DESC) l "
        "  ON l.workflow = c.workflow AND l.case_id = c.case_id "
        "WHERE c.workflow = %s AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = c.workflow "
        "AND f.case_id = c.case_id) ORDER BY c.case_id",
        [workflow, workflow],
    )
    out = []
    for case_id, version, bucket, ran in await cur.fetchall():
        if drain and ran is not None:
            continue
        if canary_percent and bucket >= canary_percent:
            continue
        if version != to:
            out.append(case_id)
    return out


async def _ready(conn: psycopg.AsyncConnection, endpoint: Endpoint, workflow: str, to: str) -> None:
    """Checks that `endpoint` is the build deployed as `to` and serves `workflow`."""
    manifest = endpoint.manifest()
    if manifest.code_version != to:
        raise ValueError(f"the endpoint imported is {manifest.code_version}, not {to}")
    if manifest.workflow(workflow) is None:
        raise ValueError(f"the endpoint imported does not serve {workflow}")
    digest = manifest_hash(manifest)
    cur = await conn.execute("SELECT 1 FROM deployed WHERE hash = %s", [digest])
    if await cur.fetchone() is None:
        raise ValueError(
            f"the endpoint imported (code version {to}, manifest {digest[:12]}) is not the build deployed: "
            f"deploy it first, or plan from the build that is deployed"
        )


async def plan_rollout(
    conn: psycopg.AsyncConnection,
    endpoint: Endpoint | None,
    workflow: str,
    to: str,
    *,
    canary_percent: int = 0,
    drain: bool = False,
) -> RolloutPlan:
    """Previews moving `workflow`'s open cases to `to`, whose code is `endpoint`, without writing anything.
    The bodies run in this process. `canary_percent` and `drain` are those of the rollout row the plan
    previews.

    Raises ValueError when `endpoint` does not serve `workflow` at `to`, is not the build deployed as `to`,
    or is None while some case would move, and lets database errors propagate."""
    _check_percent(canary_percent)
    plan = RolloutPlan(workflow=workflow, to=to)
    roots = await _moving(conn, workflow, to, canary_percent, drain)
    if not roots:
        return plan
    if endpoint is None:
        raise ValueError(
            f"{len(roots)} open cases of {workflow} move to {to}: pass the Endpoint of {to} "
            f"to preview them, or force=True"
        )
    await _ready(conn, endpoint, workflow, to)
    async with _Session(endpoint) as session:
        planner = _Planner(conn, session, workflow, to)
        await planner.load()
        for case_id in roots:
            d = CaseDiff(workflow=workflow, case_id=case_id)
            await planner.diff(case_id, d)
            plan._add(d)
    return plan


@overload
async def apply_rollout(
    conn: psycopg.AsyncConnection,
    endpoint: Endpoint | None,
    workflow: str,
    to: str,
    *,
    canary_percent: int = 0,
    drain: bool = False,
    force: Literal[False] = False,
) -> RolloutPlan: ...
@overload
async def apply_rollout(
    conn: psycopg.AsyncConnection,
    endpoint: Endpoint | None,
    workflow: str,
    to: str,
    *,
    canary_percent: int = 0,
    drain: bool = False,
    force: Literal[True],
) -> None: ...
@overload
async def apply_rollout(
    conn: psycopg.AsyncConnection,
    endpoint: Endpoint | None,
    workflow: str,
    to: str,
    *,
    canary_percent: int = 0,
    drain: bool = False,
    force: bool,
) -> RolloutPlan | None: ...
async def apply_rollout(
    conn: psycopg.AsyncConnection,
    endpoint: Endpoint | None,
    workflow: str,
    to: str,
    *,
    canary_percent: int = 0,
    drain: bool = False,
    force: bool = False,
) -> RolloutPlan | None:
    """Writes the rollout row that moves `workflow` to `to`: every case, or with `canary_percent` that
    percent of cases chosen by case ID while the rest keep the current live version. With `drain`, cases
    that have run keep the version they ran.

    Unless `force`, first plans the rollout (see plan_rollout) and raises RolloutRefused, writing nothing,
    when it would undo confirmed effects. Returns the plan it checked, or None when forced."""
    _check_percent(canary_percent)
    plan = None
    if not force:
        plan = await plan_rollout(conn, endpoint, workflow, to, canary_percent=canary_percent, drain=drain)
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
    await conn.execute(
        "INSERT INTO rollout (workflow, live, canary, canary_percent, drain, at) "
        "VALUES (%s, %s, %s, %s, %s, %s::text::mz_timestamp)",
        [workflow, live, canary, canary_percent, drain, at],
    )
    return plan


def _check_percent(p: int) -> None:
    if not 0 <= p <= 100:
        raise ValueError(f"canary_percent must be between 0 and 100, not {p}")
