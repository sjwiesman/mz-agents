"""Generates the engine SQL from manifests.

The engine SQL lives in `runtime/sql/`: `tables.sql` (durable tables),
`views/*.sql` (the decision logic, run in file-name order because later views
read earlier ones) and `maintenance.sql` (deletes). Deploy drops and recreates
every view, so the views hold no state. Only the views are a template, with
these generated parts:

    /*@STEPS@*/             (workflow, step, after): one row per workflow, its body as step `run`
    /*@STEP_ANCESTORS@*/    (workflow, step, anc_step, depth): no rows, since a workflow has one step
    /*@CASE_ARMS@*/         one `cases` arm per workflow whose cases come from a relation
    /*@CHECK_ARMS@*/        `cases` arms for hold check workflows
    /*@CHECKED_ACTIONS@*/   (action, kind) for every action with a check
    /*@REVISIT_HANDLERS@*/  (workflow, handler) for every workflow with a revisit handler, and its derived ones
    /*@DERIVED_WORKFLOWS@*/ (workflow, kind, parent) for every workflow derived from another's steps
    /*@BUDGETS@*/           (action, rate_count, rate_ms, value_limit, value_ms)
    /*@FIRST_ACTIONS@*/     (action) for every action with on_conflict "first"
    /*@UNDO_ACTIONS@*/      (action, undo) for every action that declares an undo
    /*@WORLD_ARMS@*/        one `world` arm per (relation, column) any workflow may read
    ESC(x)                  the key-component escaping expression. x must not contain parentheses

A generated relation with no rows is an empty typed SELECT, so the template's views still type-check.
"""

from __future__ import annotations

import re
from typing import Any
from dataclasses import dataclass, field
from importlib import resources

from mz_agents.protocol.keys import SINGLE_ROW_ID, escape
from mz_agents.protocol.models import RUN_STEP, Manifest, WorkflowDecl
from mz_agents.runtime.sqltext import esc, ident, lit, relation

_ESC_CALL = re.compile(r"ESC\(([^()]+)\)")


class SchemaError(ValueError):
    """Manifests that cannot be deployed together."""


def _sql_file(name: str) -> str:
    return resources.files("mz_agents.runtime").joinpath("sql", name).read_text()


def _views_template() -> str:
    """Every file of `sql/views/`, joined in file-name order."""
    files = resources.files("mz_agents.runtime").joinpath("sql", "views").iterdir()
    return "\n".join(f.read_text() for f in sorted(files, key=lambda f: f.name) if f.name.endswith(".sql"))


@dataclass
class Relation:
    """A user relation the engine reads, with every column any manifest declares."""

    name: str
    key: str | None
    columns: list[str] = field(default_factory=list)
    declared_by: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class EngineSchema:
    """The merged declarations of every live code version, and the engine SQL they produce."""

    workflows: dict[str, WorkflowDecl]
    relations: dict[str, Relation]
    manifests: tuple[Manifest, ...] = ()

    @classmethod
    def from_manifests(cls, manifests: list[Manifest]) -> EngineSchema:
        """Merges the manifests of every live code version.

        A workflow declared by several manifests must declare the same case source in each.
        Relations merge: their keys must agree, and their columns are the union. Raises SchemaError
        otherwise. Beyond that, the first manifest's declaration of a workflow is kept, and the last
        manifest's budget and conflict policy for an action win.
        """
        workflows: dict[str, WorkflowDecl] = {}
        relations: dict[str, Relation] = {}

        def add_relation(name: str, key: str | None, columns: list[str], by: str) -> None:
            rel = relations.get(name)
            if rel is None:
                rel = relations[name] = Relation(name, key)
            elif rel.key != key:
                raise SchemaError(
                    f"relation {name}: key {key!r} (from {by}) disagrees with {rel.key!r} (from {rel.declared_by})")
            rel.declared_by.append(by)
            rel.columns.extend(c for c in columns if c not in rel.columns)

        for m in manifests:
            for wf in m.workflows:
                prior = workflows.get(wf.name)
                if prior is None:
                    workflows[wf.name] = wf
                else:
                    if prior.cases != wf.cases:
                        raise SchemaError(f"workflow {wf.name}: code versions declare different case sources")
                if wf.cases is not None:
                    add_relation(wf.cases.relation, wf.cases.key, wf.cases.columns, f"{wf.name}@{m.code_version}")
            for v in m.views:
                add_relation(v.relation, v.key, v.columns, f"views@{m.code_version}")
        return cls(workflows, relations, tuple(manifests))

    def _steps(self) -> str:
        rows = [f"({lit(wf.name)}::text, {lit(RUN_STEP)}::text, NULL::text)" for wf in self._sorted_workflows()]
        if not rows:
            return "SELECT NULL::text AS workflow, NULL::text AS step, NULL::text AS after WHERE false"
        return "SELECT * FROM (VALUES\n    " + ",\n    ".join(rows) + "\n) AS t(workflow, step, after)"

    def _step_ancestors(self) -> str:
        return ("SELECT NULL::text AS workflow, NULL::text AS step, NULL::text AS anc_step, "
                "NULL::int AS depth WHERE false")

    def _case_arms(self) -> str:
        arms = []
        for wf in self._sorted_workflows():
            if wf.cases is None:
                continue
            key = ident(wf.cases.key)
            arms.append(
                f"        SELECT {lit(wf.name)}, ({key})::text, NULL::jsonb, NULL::text, NULL::text, false\n"
                f"        FROM {relation(wf.cases.relation)}\n"
                f"        WHERE {key} IS NOT NULL\n"
                f"        UNION"
            )
        return "\n".join(arms)

    def _checks(self, kind: str) -> list[str]:
        return sorted(w.check.action for w in self.workflows.values() if w.check and w.check.kind == kind)

    def _checked_actions(self) -> str:
        rows = [f"({lit(a)}::text, 'hold'::text)" for a in self._checks("hold")]
        if not rows:
            return "SELECT NULL::text AS action, NULL::text AS kind WHERE false"
        return "SELECT * FROM (VALUES " + ", ".join(rows) + ") AS t(action, kind)"

    def _pairs(self, name: str, cols: tuple[str, str], pairs: list[tuple[str, str]]) -> str:
        if not pairs:
            return f"SELECT NULL::text AS {cols[0]}, NULL::text AS {cols[1]} WHERE false"
        rows = ", ".join(f"({lit(a)}::text, {lit(b)}::text)" for a, b in sorted(pairs))
        return f"SELECT * FROM (VALUES {rows}) AS t({cols[0]}, {cols[1]})"

    def _revisit_handlers(self) -> str:
        handlers = {w.revisit.workflow: w.name for w in self.workflows.values() if w.revisit}
        pairs = [(parent, h) for parent, h in handlers.items()]
        pairs += [(w.name, handlers[w.derived.workflow]) for w in self.workflows.values()
                  if w.derived and w.derived.workflow in handlers]
        return self._pairs("revisit", ("workflow", "handler"), pairs)

    def _derived_workflows(self) -> str:
        rows = [f"({lit(w.name)}::text, {lit(w.derived.kind)}::text, {lit(w.derived.workflow)}::text)"
                for w in self._sorted_workflows() if w.derived]
        if not rows:
            return "SELECT NULL::text AS workflow, NULL::text AS kind, NULL::text AS parent WHERE false"
        return "SELECT * FROM (VALUES " + ", ".join(rows) + ") AS t(workflow, kind, parent)"

    def _budgets(self) -> str:
        actions: dict = {}
        for m in self.manifests:
            for a in m.actions:
                if a.budget is not None:
                    actions[a.name] = a.budget

        def num(v: Any) -> str:
            return "NULL" if v is None else repr(v)

        rows = [f"({lit(n)}::text, {num(b.rate_count)}::int, {num(b.rate_ms)}::bigint, "
                f"{num(b.value_limit)}::numeric, {num(b.value_ms)}::bigint)" for n, b in sorted(actions.items())]
        if not rows:
            return ("SELECT NULL::text AS action, NULL::int AS rate_count, NULL::bigint AS rate_ms, "
                    "NULL::numeric AS value_limit, NULL::bigint AS value_ms WHERE false")
        return ("SELECT * FROM (VALUES " + ", ".join(rows) +
                ") AS t(action, rate_count, rate_ms, value_limit, value_ms)")

    def _first_actions(self) -> str:
        policy: dict[str, str] = {}
        for m in self.manifests:
            for a in m.actions:
                policy[a.name] = a.on_conflict
        rows = [f"({lit(n)}::text)" for n, p in sorted(policy.items()) if p == "first"]
        if not rows:
            return "SELECT NULL::text AS action WHERE false"
        return "SELECT * FROM (VALUES " + ", ".join(rows) + ") AS t(action)"

    def _undo_actions(self) -> str:
        undo: dict[str, str | None] = {}
        for m in self.manifests:
            for a in m.actions:
                undo[a.name] = a.undo
        return self._pairs("undo", ("action", "undo"), [(a, u) for a, u in undo.items() if u is not None])

    def _check_arms(self) -> str:
        """Cases of hold check workflows, keyed by effect ID with input {effect_id, args}: an effect a live
        case declares, not held, that has no outbox row past a reservation."""
        arms = []
        if hold := self._checks("hold"):
            arms.append(
                "        SELECT DISTINCT 'hold:' || (i.val ->> 'action'), i.ref,\n"
                "               jsonb_build_object('effect_id', i.ref, 'args', i.val -> 'args'), NULL::text, NULL::text,\n"
                "               false\n"
                "        FROM declarations i\n"
                "        JOIN found c ON c.workflow = i.workflow AND c.case_id = i.case_id\n"
                f"        WHERE i.kind = 'effect' AND NOT i.held AND i.val ->> 'action' IN ({', '.join(lit(a) for a in hold)})\n"
                # The case outlives the reservation, so admission's recheck can see the
                # check's verdict. It ends once the effect is past the gate.
                "          AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref\n"
                "                          AND s.state NOT IN ('admitted', 'released'))\n"
                "        UNION")
        return "\n".join(arms)

    def _world_arms(self) -> str:
        arms = []
        for name in sorted(self.relations):
            rel = self.relations[name]
            if rel.key is None:
                row_id, where = lit(SINGLE_ROW_ID), ""
            else:
                row_id, where = esc(f"{ident(rel.key)}::text"), f"\n          WHERE {ident(rel.key)} IS NOT NULL"
            for col in rel.columns:
                prefix = lit(f"row:{escape(name)}/")
                suffix = lit(f"/{escape(col)}")
                arms.append(
                    f"          SELECT {prefix} || {row_id} || {suffix} AS key,\n"
                    f"                 coalesce(to_jsonb({ident(col)}), 'null'::jsonb) AS val\n"
                    f"          FROM {relation(name)}{where}\n"
                    f"UNION ALL"
                )
        return "\n".join(arms)

    def _sorted_workflows(self) -> list[WorkflowDecl]:
        return [self.workflows[n] for n in sorted(self.workflows)]

    def tables_sql(self) -> str:
        return _sql_file("tables.sql")

    def views_sql(self) -> str:
        """The views template with every marker filled and every ESC() expanded."""
        sql = _views_template()
        for marker, text in (
            ("STEPS", self._steps()),
            ("STEP_ANCESTORS", self._step_ancestors()),
            ("CASE_ARMS", self._case_arms()),
            ("CHECK_ARMS", self._check_arms()),
            ("CHECKED_ACTIONS", self._checked_actions()),
            ("REVISIT_HANDLERS", self._revisit_handlers()),
            ("DERIVED_WORKFLOWS", self._derived_workflows()),
            ("BUDGETS", self._budgets()),
            ("FIRST_ACTIONS", self._first_actions()),
            ("UNDO_ACTIONS", self._undo_actions()),
            ("WORLD_ARMS", self._world_arms()),
        ):
            token = f"/*@{marker}@*/"
            if token not in sql:
                raise AssertionError(f"the views template lost its {token} marker")
            sql = sql.replace(token, text)
        return _ESC_CALL.sub(lambda m: esc(m.group(1)), sql)

    def maintenance_sql(self) -> str:
        return _sql_file("maintenance.sql")
