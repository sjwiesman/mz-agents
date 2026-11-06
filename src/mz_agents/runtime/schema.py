"""Generates the engine SQL from manifests.

The engine SQL lives in `runtime/sql/`: `tables.sql` (durable tables),
`views/*.sql` (the decision logic, run in file-name order because later views
read earlier ones) and `maintenance.sql` (deletes). Deploy drops and recreates
every view, so the views hold no state. Only the views are a template, with
these generated parts:

    /*@STEPS@*/             (workflow, step, after) for every declared step
    /*@STEP_ANCESTORS@*/    (workflow, step, anc_step, depth), computed here
    /*@CASE_ARMS@*/         one `cases` arm per workflow whose cases come from a relation
    /*@CHECK_ARMS@*/        `cases` arms for confirm and hold check workflows
    /*@CHECKED_ACTIONS@*/   (action, kind) for every action with a check
    /*@REVISIT_HANDLERS@*/  (workflow, step) for every revisit handler
    /*@FAILURE_HANDLERS@*/  (workflow, action) for every on-failed handler
    /*@BUDGETS@*/           (action, rate_count, rate_ms, value_limit, value_ms)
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
from mz_agents.protocol.models import Manifest, WorkflowDecl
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
    """A user relation the engine reads, with every column any workflow imports."""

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

        A workflow declared by several manifests must declare the same steps and case source in each.
        Relations merge: their keys must agree, and their columns are the union. Raises SchemaError
        otherwise. Beyond that, the first manifest's declaration of a workflow is kept, and the last
        manifest's budget for an action wins.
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
                    if {(s.name, s.after) for s in prior.steps} != {(s.name, s.after) for s in wf.steps}:
                        raise SchemaError(f"workflow {wf.name}: code versions declare different steps")
                    if prior.cases != wf.cases:
                        raise SchemaError(f"workflow {wf.name}: code versions declare different case sources")
                by = f"{wf.name}@{m.code_version}"
                for v in wf.views:
                    add_relation(v.relation, v.key, v.columns, by)
                if wf.cases is not None:
                    add_relation(wf.cases.relation, wf.cases.key, wf.cases.columns, by)
        return cls(workflows, relations, tuple(manifests))

    def _steps(self) -> str:
        rows = [
            f"({lit(wf.name)}::text, {lit(s.name)}::text, {lit(s.after) if s.after else 'NULL'}::text)"
            for wf in self._sorted_workflows() for s in wf.steps
        ]
        if not rows:
            return "SELECT NULL::text AS workflow, NULL::text AS step, NULL::text AS after WHERE false"
        return "SELECT * FROM (VALUES\n    " + ",\n    ".join(rows) + "\n) AS t(workflow, step, after)"

    def _step_ancestors(self) -> str:
        rows = []
        for wf in self._sorted_workflows():
            after = {s.name: s.after for s in wf.steps}
            for s in wf.steps:
                anc, depth = after[s.name], 1
                while anc is not None:
                    rows.append(f"({lit(wf.name)}::text, {lit(s.name)}::text, {lit(anc)}::text, {depth})")
                    anc, depth = after[anc], depth + 1
        if not rows:
            return ("SELECT NULL::text AS workflow, NULL::text AS step, NULL::text AS anc_step, "
                    "NULL::int AS depth WHERE false")
        return "SELECT * FROM (VALUES\n    " + ",\n    ".join(rows) + "\n) AS t(workflow, step, anc_step, depth)"

    def _case_arms(self) -> str:
        arms = []
        for wf in self._sorted_workflows():
            if wf.cases is None:
                continue
            key = ident(wf.cases.key)
            arms.append(
                f"        SELECT {lit(wf.name)}, ({key})::text, NULL::jsonb, NULL::text, NULL::text\n"
                f"        FROM {relation(wf.cases.relation)}\n"
                f"        WHERE {key} IS NOT NULL\n"
                f"        UNION"
            )
        return "\n".join(arms)

    def _checks(self, kind: str) -> list[str]:
        return sorted(w.check.action for w in self.workflows.values() if w.check and w.check.kind == kind)

    def _checked_actions(self) -> str:
        rows = [f"({lit(a)}::text, {lit(k)}::text)" for k in ("confirm", "hold") for a in self._checks(k)]
        if not rows:
            return "SELECT NULL::text AS action, NULL::text AS kind WHERE false"
        return "SELECT * FROM (VALUES " + ", ".join(rows) + ") AS t(action, kind)"

    def _pairs(self, name: str, cols: tuple[str, str], pairs: list[tuple[str, str]]) -> str:
        if not pairs:
            return f"SELECT NULL::text AS {cols[0]}, NULL::text AS {cols[1]} WHERE false"
        rows = ", ".join(f"({lit(a)}::text, {lit(b)}::text)" for a, b in sorted(pairs))
        return f"SELECT * FROM (VALUES {rows}) AS t({cols[0]}, {cols[1]})"

    def _revisit_handlers(self) -> str:
        return self._pairs("revisit", ("workflow", "step"), [
            (w.revisit.workflow, w.revisit.step) for w in self.workflows.values() if w.revisit])

    def _failure_handlers(self) -> str:
        return self._pairs("failed", ("workflow", "action"), [
            (w.on_failed.workflow, w.on_failed.action) for w in self.workflows.values() if w.on_failed])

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

    def _check_arms(self) -> str:
        """Cases of check workflows, keyed by effect ID with input {effect_id, args}. A confirm case is an
        executed effect awaiting proof. A hold case is an effect a latest run declares that has no outbox
        row past a reservation."""
        arms = []
        if confirm := self._checks("confirm"):
            arms.append(
                "        SELECT 'confirm:' || s.action, s.effect_id,\n"
                "               jsonb_build_object('effect_id', s.effect_id, 'args', s.args), NULL::text, NULL::text\n"
                "        FROM effect_state s\n"
                f"        WHERE s.state = 'executed' AND s.action IN ({', '.join(lit(a) for a in confirm)})\n"
                "        UNION")
        if hold := self._checks("hold"):
            arms.append(
                "        SELECT DISTINCT 'hold:' || (i.val ->> 'action'), i.ref,\n"
                "               jsonb_build_object('effect_id', i.ref, 'args', i.val -> 'args'), NULL::text, NULL::text\n"
                "        FROM intents i\n"
                "        JOIN latest_run l USING (run_id)\n"
                f"        WHERE i.kind = 'effect' AND i.val ->> 'action' IN ({', '.join(lit(a) for a in hold)})\n"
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
            ("FAILURE_HANDLERS", self._failure_handlers()),
            ("BUDGETS", self._budgets()),
            ("WORLD_ARMS", self._world_arms()),
        ):
            token = f"/*@{marker}@*/"
            if token not in sql:
                raise AssertionError(f"the views template lost its {token} marker")
            sql = sql.replace(token, text)
        return _ESC_CALL.sub(lambda m: esc(m.group(1)), sql)

    def maintenance_sql(self) -> str:
        return _sql_file("maintenance.sql")
