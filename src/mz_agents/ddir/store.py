"""The engine's tables, held by the runtime, and the rows each write feeds to the engine program.

The runtime is the engine's only writer. It keeps every row it writes, with its text and JSON, and feeds
the engine the integers the program decides on (`engine.ddp` documents each input). Lookups of what the
runtime wrote itself, such as a case's previous run or a call's request, read these tables; every
decision reads the program's outputs.

Each `record_*` method updates the tables and returns the engine rows to write, as
`(input, key, val, diff)`, for `Engine.write`. The caller writes them in one epoch.
"""

from __future__ import annotations

import itertools
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from mz_agents.ddir.codec import NULL, Names
from mz_agents.ddir.engine import CASE_SCOPE, Engine
from mz_agents.protocol import wire
from mz_agents.protocol.keys import (
    checkpoint_key,
    child_result_key,
    events_key,
    events_since_key,
    events_since_source,
    input_key,
    loop_of,
    outcome_key,
    parse_key,
    result_key,
    row_key,
    sealed_key,
)

Row = tuple[str, Any, Any, int]

STATUS = {"done": 1, "pending": 2, "failed": 3}
KIND = {"tool": 1, "person": 2}
STATE = {"attempting": 2, "confirmed": 3, "failed": 4, "unknown": 5}


def chain(scope: str | None) -> list[str]:
    """`scope` and every scope enclosing it: each prefix that ends before a `/`, as the SQL engine's
    `substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'` matches them."""
    if scope is None:
        return []
    return [scope, *(scope[:i] for i, c in enumerate(scope) if c == "/")]


@dataclass
class Run:
    run_id: str
    workflow: str
    case_id: str
    version: int
    status: str
    finished: bool
    output: Any
    error: str | None
    reason: str
    read_at: int
    at: int
    code_version: str
    input: Any  # The case's input as the run read it.
    reads: list[dict] = field(default_factory=list)  # {key, val (wire text or None), ref, fire_at, scope}
    effects: list[dict] = field(default_factory=list)  # {effect_id, action, key, args, ready_at, scope, ...}
    children: list[dict] = field(default_factory=list)  # {workflow, case_id, input, retain_ms, scope}
    scopes: list[dict] = field(default_factory=list)  # {scope, output, input}
    logs: list[Any] = field(default_factory=list)


@dataclass
class Request:
    workflow: str
    fingerprint: str
    kind: str
    request: dict
    at: int
    code_version: str


class Store:
    """The engine's tables. Not thread-safe: use it from the runtime's event loop."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.names: Names = engine.names
        self.runs: dict[str, Run] = {}
        self.by_case: dict[tuple[str, str], list[Run]] = defaultdict(list)
        self.requests: dict[str, Request] = {}  # Newest per fingerprint.
        self.results: dict[str, list[tuple[Any, str | None, int, int | None]]] = defaultdict(list)
        self.outbox: dict[str, list[dict]] = defaultdict(list)
        self.seals: dict[tuple[str, str, str], dict] = {}  # Sealed rows, timers included.
        self.starts: dict[tuple[str, str], Any] = {}
        self.cancels: set[tuple[str, str]] = set()
        self.responses: dict[str, list[dict]] = defaultdict(list)
        self.world: dict[str, dict[str, dict]] = defaultdict(dict)  # relation -> row id -> row
        self.events: dict[tuple[str, str, str], list[tuple[Any, int]]] = defaultdict(list)  # (payload, at)
        self._tails: dict[str, set[int]] = defaultdict(set)  # events: key -> the starts of its events_since: keys
        self._values: dict[str, tuple[int, int]] = {}  # key -> (since, value) fed to `values`
        self.effect_values: dict[str, int] = {}  # effect -> the largest value declared for it, times 1000
        self.pauses: set[tuple[str | None, str]] = set()
        self.resolutions: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
        self._requests = itertools.count(1)

    # Names.

    def _n(self, text: str) -> int:
        return self.names.name(text)

    def _v(self, value: Any) -> int:
        return self.names.value(value)

    def _epoch(self, ms: int | None) -> int:
        return 0 if ms is None else self.engine.epoch_at(ms)

    def request_id(self) -> int:
        """A fresh ID for an admission or seal request. Later requests have larger IDs."""
        return next(self._requests)

    # Lookups.

    def newest(self, workflow: str, case_id: str) -> Run | None:
        runs = self.by_case.get((workflow, case_id))
        return max(runs, key=lambda r: (r.version, r.run_id)) if runs else None

    def timers(self, workflow: str, case_id: str) -> dict[str, int]:
        """The case's deadlines by their timed read key."""
        return {
            scope.removeprefix("timer:"): row["fire_at"]
            for (wf, case, scope), row in self.seals.items()
            if wf == workflow and case == case_id and scope.startswith("timer:")
        }

    def case_input(self, workflow: str, case_id: str) -> Any:
        """The input the case's newest run read, or None."""
        run = self.newest(workflow, case_id)
        return None if run is None else run.input

    # Writes.

    def record_run(self, run: Run, new_requests: list[Request], timers: dict[str, int]) -> list[Row]:
        """A run, its intents, the requests it makes for the first time or again, and the deadlines it
        moves (`timers`, by timed read key, kept here only: no view reads them)."""
        self.runs[run.run_id] = run
        self.by_case[(run.workflow, run.case_id)].append(run)
        rn, wf, case = self._n(run.run_id), self._n(run.workflow), self._n(run.case_id)
        at = self.engine.epoch
        rows: list[Row] = [
            ("runs", (rn,), (wf, case, run.version, STATUS[run.status], int(run.finished), at), 1),
        ]
        for r in run.reads:
            val = NULL if r["val"] is None else self.names.value_of_text(r["val"])
            fire = self._epoch(r["fire_at"])
            fired = NULL
            if r["fire_at"] is not None and r["ref"] is None:
                fired = self._v({"fired_at": str(r["fire_at"])})
            scopes = [self._n(s) for s in chain(r["scope"])]
            rows.append(
                (
                    "reads",
                    (rn, self._n(r["key"]), self.names.opt(r["scope"])),
                    (val, fire, fired, self.names.opt(r["ref"]), scopes),
                    1,
                )
            )
        for e in run.effects:
            if e.get("value") is not None:
                milli = round(float(e["value"]) * 1000)
                old = self.effect_values.get(e["effect_id"])
                if old is None or milli > old:
                    self.effect_values[e["effect_id"]] = milli
                    eff = (self._n(e["effect_id"]),)
                    if old is not None:
                        rows.append(("effect_values", eff, (old,), -1))
                    rows.append(("effect_values", eff, (milli,), 1))
            ready = self._epoch(e["ready_at"])
            payload = (self._n(e["action"]), self._n(e["key"]), ready, self._n(outcome_key(e["effect_id"])))
            rows.append(
                ("decls", (rn, 1, self._n(e["effect_id"])), (*payload, [self._n(s) for s in chain(e["scope"])]), 1)
            )
        for c in run.children:
            payload = (
                self._n(c["workflow"]),
                self._n(c["case_id"]),
                self._n(input_key(c["workflow"], c["case_id"])),
                self._v(c["input"]),
            )
            child = self._n(f"child:{c['workflow']}/{c['case_id']}")
            rows.append(("decls", (rn, 2, child), (*payload, [self._n(s) for s in chain(c["scope"])]), 1))
        for d in run.scopes:
            prev = d["input"].get("prev") if isinstance(d["input"], dict) else None
            rows.append(("scopes_done", (rn, self._n(d["scope"])), (self.names.opt(prev),), 1))
        for r in run.reads:
            if r["key"].startswith("events_since:"):
                source, start = events_since_source(r["key"])
                if start not in self._tails[source]:
                    self._tails[source].add(start)
                    rows += self._tail_values(source)
        if run.status == "failed":
            failed = {"status": "failed", "output": None, "error": run.error, "input": run.input}
            rows.append(("failures", (rn,), (self._n(child_result_key(run.workflow, run.case_id)), self._v(failed)), 1))
        for req in new_requests:
            first = req.fingerprint not in self.requests
            self.requests[req.fingerprint] = req
            if first:
                case_id = req.request["case"]
                rows.append(
                    (
                        "requests",
                        (self._n(req.fingerprint),),
                        (self._n(req.workflow), self._n(case_id), KIND[req.kind], self._n(result_key(req.fingerprint))),
                        1,
                    )
                )
        for key, fire_at in timers.items():
            self.seals[(run.workflow, run.case_id, "timer:" + key)] = {"run_id": run.run_id, "fire_at": fire_at}
        return rows

    def record_result(self, fingerprint: str, result: Any, error: str | None, expires_in: int | None) -> list[Row]:
        """A call's answer, expiring `expires_in` ms after it lands when set."""
        at = self.engine.write_time()
        expires_at = None if expires_in is None else at + expires_in
        self.results[fingerprint].append((None if error else result, error, at, expires_at))
        val = self._v({"result": None if error else result, "error": error})
        key = self._n(result_key(fingerprint))
        return [("results", (self._n(fingerprint),), (key, val, self.engine.epoch, self._epoch(expires_at)), 1)]

    def record_response(self, fingerprint: str, response: dict) -> list[Row]:
        """An answer to a request to a person: {outcome, note, approver, shown, edited}."""
        self.responses[fingerprint].append(response)
        result = {k: response[k] for k in ("outcome", "note", "approver", "edited")}
        val = self._v({"result": result, "error": None})
        return [("responses", (self._n(fingerprint),), (self._n(result_key(fingerprint)), val, self.engine.epoch), 1)]

    def record_outbox(
        self,
        effect: dict,
        state: str,
        *,
        error: str | None = None,
        result: Any = None,
    ) -> list[Row]:
        """One outbox row of an effect: {effect_id, action, key, args, workflow}."""
        at = self.engine.write_time()
        self.outbox[effect["effect_id"]].append({**effect, "state": state, "error": error, "result": result, "at": at})
        outcome = NULL
        if state != "attempting":
            outcome = self._v({"state": state, "result": result, "error": error})
        return [
            (
                "outbox",
                (self._n(effect["effect_id"]),),
                (
                    self._n(effect["action"]),
                    self._n(effect["key"]),
                    STATE[state],
                    self.engine.epoch,
                    self._n(outcome_key(effect["effect_id"])),
                    outcome,
                ),
                1,
            )
        ]

    def record_seal(self, workflow: str, case_id: str, scope: str, run_id: str, output: Any, input: Any) -> list[Row]:
        """A `sealed` row. A case seal's key is the case's `result:case:` key, a step's its `sealed:` key. An
        iteration's seal also moves its loop's `checkpoint:` key to the newest sealed iteration."""
        at = self.engine.write_time()
        self.seals[(workflow, case_id, scope)] = {"run_id": run_id, "output": output, "input": input, "at": at}
        if scope == CASE_SCOPE:
            key = child_result_key(workflow, case_id)
            val = {"status": "done", "output": output, "error": None, "input": input}
        else:
            key = sealed_key(workflow, case_id, scope)
            val = {"status": "done", "output": output, "input": input}
        prev = input.get("prev") if isinstance(input, dict) and scope != CASE_SCOPE else None
        iteration = loop_of(scope) if scope != CASE_SCOPE else None
        checkpoint = None if iteration is None else checkpoint_key(workflow, case_id, iteration[0])
        rows: list[Row] = [
            (
                "seals",
                (self._n(workflow), self._n(case_id), self._n(scope)),
                (
                    self._n(run_id),
                    self.engine.epoch,
                    self._n(key),
                    self._v(val),
                    self.names.opt(checkpoint),
                    self.names.opt(prev),
                ),
                1,
            )
        ]
        if iteration is not None:
            loop, _ = iteration
            newest = max(
                (
                    (loop_of(sc)[1], row)
                    for (wf, case, sc), row in self.seals.items()
                    if wf == workflow and case == case_id and sc != CASE_SCOPE and (loop_of(sc) or ("",))[0] == loop
                ),
                key=lambda x: x[0],
            )
            idx, row = newest
            point = {"status": "done", "index": idx, "output": row["output"], "input": row["input"]}
            rows += self._set_value(checkpoint, self.engine.epoch_at(row["at"]), point)
        return rows

    def _set_value(self, key: str, since: int, value: Any) -> list[Row]:
        """Rows replacing the `values` row of `key` with (since, value), or removing it when value is None."""
        rows: list[Row] = []
        old = self._values.pop(key, None)
        if old is not None:
            rows.append(("values", (self._n(key),), old, -1))
        if value is not None:
            new = (since, self._v(value))
            self._values[key] = new
            rows.append(("values", (self._n(key),), new, 1))
        return _consolidate(rows)

    def record_event(self, workflow: str, case_id: str, name: str, payload: Any) -> list[Row]:
        """An event sent to a case: its `events:` key holds every payload in order, appeared with the first,
        and each `events_since:` key a run read holds those after its start."""
        stream = self.events[(workflow, case_id, name)]
        stream.append((payload, self.engine.write_time()))
        source = events_key(workflow, case_id, name)
        since = self.engine.epoch_at(stream[0][1])
        return self._set_value(source, since, [p for p, _ in stream]) + self._tail_values(source)

    def _tail_values(self, source: str) -> list[Row]:
        """The `events_since:` values of every tail of `source` a run read."""
        wf, case, name = _stream(source)
        payloads = [p for p, _ in self.events.get((wf, case, name), [])]
        rows: list[Row] = []
        for start in sorted(self._tails[source]):
            rest = payloads[start:]
            rows += self._set_value(events_since_key(wf, case, name, start), 0, rest or None)
        return rows

    def manifest_rows(self, manifests: list[Any]) -> list[Row]:
        """Each action's budget, in epochs and value times 1000, and the actions whose conflicts go to the
        version ready first."""
        rows: list[Row] = []
        seen: set[str] = set()
        per = self.engine.epoch_ms
        for m in manifests:
            for a in m.actions:
                if a.name in seen:
                    continue
                seen.add(a.name)
                if a.budget is not None:
                    b = a.budget
                    rows.append(
                        (
                            "budgets",
                            (self._n(a.name),),
                            (
                                b.rate_count or 0,
                                -(-(b.rate_ms or 0) // per),
                                -1 if b.value_limit is None else round(b.value_limit * 1000),
                                -(-(b.value_ms or 0) // per),
                            ),
                            1,
                        )
                    )
                if a.on_conflict == "first":
                    rows.append(("first_actions", (self._n(a.name),), (), 1))
        return rows

    def record_pause(self, workflow: str | None, action: str, paused: bool) -> list[Row]:
        """Pauses or resumes the effects of `action` (`*` for every action) declared by `workflow` (None for
        every workflow)."""
        if ((workflow, action) in self.pauses) == paused:
            return []
        if paused:
            self.pauses.add((workflow, action))
        else:
            self.pauses.discard((workflow, action))
        return [("pauses", (self.names.opt(workflow), self._n(action)), (), 1 if paused else -1)]

    def record_resolution(self, action: str, key: str, effect_id: str) -> list[Row]:
        """An operator's choice of the version of (action, key) that may run."""
        self.resolutions[(action, key)].append((self.engine.write_time(), effect_id))
        return [("resolutions", (self._n(action), self._n(key)), (self.engine.epoch, self._n(effect_id)), 1)]

    def record_start(self, workflow: str, case_id: str, input: Any) -> list[Row]:
        self.starts[(workflow, case_id)] = input
        wf, case = self._n(workflow), self._n(case_id)
        return [("starts", (wf, case), (self._n(input_key(workflow, case_id)), self._v(input)), 1)]

    def record_cancel(self, workflow: str, case_id: str) -> list[Row]:
        if (workflow, case_id) in self.cancels:
            return []
        self.cancels.add((workflow, case_id))
        return [("cancels", (self._n(workflow), self._n(case_id)), (), 1)]

    def world_rows(
        self, relation: str, row_id: str, row: dict | None, columns: list[str], case_of: list[str]
    ) -> list[Row]:
        """Replaces the row `row_id` of a user relation (None deletes it): one `row:` key per column, and a
        case of each workflow in `case_of` whose case relation it is."""
        old = self.world[relation].get(row_id)
        rows: list[Row] = []
        for value, diff in ((old, -1), (row, 1)):
            if value is None:
                continue
            for c in columns:
                rows.append(("world", (self._n(row_key(relation, row_id, c)),), (self._v(value.get(c)),), diff))
            for wf in case_of:
                rows.append(("case_rows", (self._n(wf), self._n(row_id)), (), diff))
        if row is None:
            self.world[relation].pop(row_id, None)
        else:
            self.world[relation][row_id] = row
        return _consolidate(rows)


def _consolidate(rows: list[Row]) -> list[Row]:
    """Rows with their diffs summed, dropping the ones that cancel."""
    total: dict[tuple, int] = defaultdict(int)
    order: list[tuple] = []
    for name, key, val, diff in rows:
        k = (name, key, _hashable(val))
        if k not in total:
            order.append((name, key, val))
        total[k] += diff
    return [(n, k, v, total[(n, k, _hashable(v))]) for n, k, v in order if total[(n, k, _hashable(v))] != 0]


def _hashable(v: Any) -> Any:
    if isinstance(v, list):
        return tuple(_hashable(x) for x in v)
    if isinstance(v, tuple):
        return tuple(_hashable(x) for x in v)
    return v


def wire_value(text: str | None) -> Any:
    return None if text is None else wire.loads(text)


def _stream(source: str) -> tuple[str, str, str]:
    wf, case, name = parse_key(source).components
    return wf, case, name
