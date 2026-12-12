"""Generates the engine SQL from manifests.

The engine SQL lives in `runtime/sql/`: `tables.sql` (durable tables),
`views/*.sql` (the decision logic, run in file-name order because later views
read earlier ones) and `maintenance.sql` (deletes and moves to the archive
tables). Deploy drops and recreates every view, so the views hold no state. The
views and the maintenance are templates, with these generated parts:

    /*@WORKFLOWS@*/         (workflow): every workflow the manifests declare
    /*@CASE_ROWS@*/         (workflow, row_key) for every row of every case relation
    /*@GRACES@*/            (workflow, grace_ms) for every workflow whose cases come from a relation
    /*@CHECK_ARMS@*/        `cases` arms for hold check workflows
    /*@CHECKED_ACTIONS@*/   (action, kind) for every action with a check
    /*@BUDGETS@*/           (action, budget, rate_count, rate_ms, value_limit, value_ms, on_exceed, count_undone)
    /*@FIRST_ACTIONS@*/     (action) for every action with on_conflict "first"
    /*@UNDO_ACTIONS@*/      (action, undo) for every action that declares an undo
    /*@UPDATE_ACTIONS@*/    (action, update) for every action that declares an update
    /*@WORLD_ROWS@*/        one `world_rows` arm per (relation, column) any workflow may read
    /*@WORLD_ARMS@*/        the same arms in `world`, each over the rows of its relation some live run reads
    /*@CASE_RELATIONS@*/    (maintenance) (workflow, case_id) for every row of a case relation
    /*@RETENTION@*/         (maintenance) the retention period, an interval literal
    ESC(x)                  the key-component escaping expression. x must not contain parentheses

A generated relation with no rows is an empty typed SELECT, so the template's views still type-check.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import timedelta
from importlib import resources
from typing import Any

from mz_workflows.protocol.keys import escape
from mz_workflows.protocol.models import ActionDecl, Manifest, WorkflowDecl
from mz_workflows.runtime.sqltext import column, esc, ident, lit, relation

DEFAULT_RETENTION = timedelta(days=7)

_ESC_CALL = re.compile(r"ESC\(([^()]+)\)")


class SchemaError(ValueError):
    """Manifests that cannot be deployed together."""


def _sql_file(name: str) -> str:
    return resources.files("mz_workflows.runtime").joinpath("sql", name).read_text()


def tables_sql() -> str:
    """The engine's tables, which no manifest changes."""
    return _sql_file("tables.sql")


# What the generated SQL holds one row per action for, so every manifest of a set must agree on it.
_ENGINE_VISIBLE = ("budgets", "on_conflict", "settle_ms", "undo", "update", "detail")


def _views_template() -> str:
    """Every file of `sql/views/`, joined in file-name order."""
    files = resources.files("mz_workflows.runtime").joinpath("sql", "views").iterdir()
    return "\n".join(f.read_text() for f in sorted(files, key=lambda f: f.name) if f.name.endswith(".sql"))


@dataclass
class Relation:
    """A user relation the engine reads, with every column any manifest declares."""

    name: str
    key: str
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
        otherwise. An action declared by several manifests must declare the same budgets, conflict
        policy, settle window, undo, update and detail fields in each: the engine holds one of each per
        action. Retry and idempotency may differ by version. Beyond that, the first manifest's declaration
        of a workflow is kept.
        """
        workflows: dict[str, WorkflowDecl] = {}
        actions: dict[str, tuple[ActionDecl, str]] = {}
        relations: dict[str, Relation] = {}

        def add_relation(name: str, key: str, columns: list[str], by: str) -> None:
            rel = relations.get(name)
            if rel is None:
                rel = relations[name] = Relation(name, key)
            elif rel.key != key:
                raise SchemaError(
                    f"relation {name}: key {key!r} (from {by}) disagrees with {rel.key!r} (from {rel.declared_by})"
                )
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
            for a in m.actions:
                first, by = actions.setdefault(a.name, (a, m.code_version))
                differ = [f for f in _ENGINE_VISIBLE if getattr(first, f) != getattr(a, f)]
                if differ:
                    raise SchemaError(
                        f"action {a.name}: code versions {by} and {m.code_version} declare different "
                        f"{', '.join(differ)}. Give the changed action a new name, or retire {by} first"
                    )
        return cls(workflows, relations, tuple(manifests))

    def _workflows(self) -> str:
        rows = [f"({lit(wf.name)}::text)" for wf in self._sorted_workflows()]
        if not rows:
            return "SELECT NULL::text AS workflow WHERE false"
        return "SELECT * FROM (VALUES\n    " + ",\n    ".join(rows) + "\n) AS t(workflow)"

    def _case_rows(self) -> str:
        arms = [
            f"SELECT {lit(wf.name)}::text AS workflow, ({ident(wf.cases.key)})::text AS row_key\n"
            f"FROM {relation(wf.cases.relation)}\n"
            f"WHERE {ident(wf.cases.key)} IS NOT NULL"
            for wf in self._sorted_workflows()
            if wf.cases is not None
        ]
        if not arms:
            return "SELECT NULL::text AS workflow, NULL::text AS row_key WHERE false"
        return "\nUNION ALL\n".join(arms)

    def _graces(self) -> str:
        rows = [f"({lit(wf.name)}::text, {wf.grace_ms}::bigint)" for wf in self._sorted_workflows() if wf.cases]
        if not rows:
            return "SELECT NULL::text AS workflow, NULL::bigint AS grace_ms WHERE false"
        return "SELECT * FROM (VALUES " + ", ".join(rows) + ") AS t(workflow, grace_ms)"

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

    def _budgets(self) -> str:
        budgets: dict = {}
        for m in self.manifests:
            for a in m.actions:
                if a.budgets:
                    budgets[a.name] = a.budgets

        def num(v: Any) -> str:
            return "NULL" if v is None else repr(v)

        cols = "action, budget, rate_count, rate_ms, value_limit, value_ms, on_exceed, count_undone"
        rows = [
            f"({lit(n)}::text, {lit(b.name)}::text, {num(b.rate_count)}::int, {num(b.rate_ms)}::bigint, "
            f"{num(b.value_limit)}::numeric, {num(b.value_ms)}::bigint, {lit(b.on_exceed)}::text, "
            f"{'true' if b.count_undone else 'false'})"
            for n, bs in sorted(budgets.items())
            for b in bs
        ]
        if not rows:
            return (
                "SELECT NULL::text AS action, NULL::text AS budget, NULL::int AS rate_count, NULL::bigint AS rate_ms, "
                "NULL::numeric AS value_limit, NULL::bigint AS value_ms, NULL::text AS on_exceed, "
                "NULL::bool AS count_undone WHERE false"
            )
        return "SELECT * FROM (VALUES " + ", ".join(rows) + f") AS t({cols})"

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

    def _detail_fields(self) -> str:
        detail: dict[str, list[str]] = {}
        for m in self.manifests:
            for a in m.actions:
                detail[a.name] = a.detail
        return self._pairs("detail", ("action", "field"), [(a, f) for a, fields in detail.items() for f in fields])

    def _update_actions(self) -> str:
        update: dict[str, str | None] = {}
        for m in self.manifests:
            for a in m.actions:
                update[a.name] = a.update
        return self._pairs("update", ("action", "update"), [(a, u) for a, u in update.items() if u is not None])

    def _check_arms(self) -> str:
        """Cases of hold check workflows, keyed by effect ID with input {effect_id, args}: an effect a live
        case declares, not held, that has no outbox row past a reservation."""
        arms = []
        if hold := self._checks("hold"):
            arms.append(
                "        SELECT DISTINCT 'hold:' || (i.val ->> 'action'), i.ref,\n"
                "               jsonb_build_object('effect_id', i.ref, 'args', i.val -> 'args'), "
                "NULL::text, NULL::text,\n"
                "               false\n"
                "        FROM declarations i\n"
                "        JOIN found c ON c.workflow = i.workflow AND c.case_id = i.case_id\n"
                "        WHERE i.kind = 'effect' AND NOT i.held "
                f"AND i.val ->> 'action' IN ({', '.join(lit(a) for a in hold)})\n"
                # The case outlives the reservation, so admission's recheck can see the
                # check's verdict. It ends once the effect is past the gate.
                "          AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref\n"
                "                          AND s.state NOT IN ('admitted', 'released'))\n"
                "        UNION"
            )
        return "\n".join(arms)

    def _world_columns(self, name: str, source: str) -> list[str]:
        """One SELECT per column of relation `name`, read from `source`: the column's `row:` key and value."""
        rel = self.relations[name]
        row_id = esc(f"{ident(rel.key)}::text")
        prefix = lit(f"row:{escape(name)}/")
        return [
            f"          SELECT {prefix} || {row_id} || {lit(f'/{escape(col)}')} AS key,\n"
            f"                 coalesce(to_jsonb({column(col)}), 'null'::jsonb) AS val\n"
            f"          FROM {source}"
            for col in rel.columns
        ]

    def _world_rows(self) -> str:
        arms = []
        for name in sorted(self.relations):
            rel = self.relations[name]
            where = f"\n          WHERE {ident(rel.key)} IS NOT NULL"
            arms += [arm + where for arm in self._world_columns(name, relation(name))]
        if not arms:
            return "SELECT NULL::text AS key, NULL::jsonb AS val WHERE false"
        return "\nUNION ALL\n".join(arms)

    def _world_arms(self) -> str:
        """A CTE per relation of the rows `read_rows` names, then an arm per column over it, each ending in
        UNION ALL. Filtering the relation on its key before the columns become keys keeps one row per
        relation row, not one per key, in the semi-join."""
        ctes, arms = [], []
        for i, name in enumerate(sorted(self.relations)):
            rel = self.relations[name]
            reads = f"SELECT row_id FROM read_rows WHERE relation = {lit(escape(name))}"
            where = f"{ident(rel.key)} IS NOT NULL AND ({ident(rel.key)})::text IN ({reads})"
            ctes.append(f",\nread_{i} AS (\n    SELECT * FROM {relation(name)}\n    WHERE {where})")
            arms += [arm + "\nUNION ALL" for arm in self._world_columns(name, f"read_{i}")]
        return "".join(ctes) + "\n" + "\n".join(arms)

    def _case_relations(self) -> str:
        arms = []
        for wf in self._sorted_workflows():
            if wf.cases is None:
                continue
            key = ident(wf.cases.key)
            arms.append(
                f"SELECT {lit(wf.name)}::text AS workflow, ({key})::text AS case_id "
                f"FROM {relation(wf.cases.relation)} WHERE {key} IS NOT NULL"
            )
        if not arms:
            return "SELECT NULL::text AS workflow, NULL::text AS case_id WHERE false"
        return "\n    UNION ALL ".join(arms)

    def _sorted_workflows(self) -> list[WorkflowDecl]:
        return [self.workflows[n] for n in sorted(self.workflows)]

    def tables_sql(self) -> str:
        return tables_sql()

    def views_sql(self) -> str:
        """The views template with every marker filled and every ESC() expanded."""
        sql = _views_template()
        for marker, text in (
            ("WORKFLOWS", self._workflows()),
            ("CASE_ROWS", self._case_rows()),
            ("GRACES", self._graces()),
            ("CHECK_ARMS", self._check_arms()),
            ("CHECKED_ACTIONS", self._checked_actions()),
            ("BUDGETS", self._budgets()),
            ("FIRST_ACTIONS", self._first_actions()),
            ("UNDO_ACTIONS", self._undo_actions()),
            ("UPDATE_ACTIONS", self._update_actions()),
            ("DETAIL_FIELDS", self._detail_fields()),
            ("WORLD_ROWS", self._world_rows()),
            ("WORLD_ARMS", self._world_arms()),
        ):
            token = f"/*@{marker}@*/"
            if token not in sql:
                raise AssertionError(f"the views template lost its {token} marker")
            sql = sql.replace(token, text)
        return _ESC_CALL.sub(lambda m: esc(m.group(1)), sql)

    def maintenance_sql(self, retention: timedelta = DEFAULT_RETENTION) -> str:
        """The maintenance statements, archiving sealed cases `retention` after they sealed, or once their
        retained result expired."""
        sql = _sql_file("maintenance.sql")
        for marker, text in (
            ("CASE_RELATIONS", self._case_relations()),
            ("RETENTION", f"INTERVAL '{int(retention.total_seconds() * 1000)} milliseconds'"),
        ):
            token = f"/*@{marker}@*/"
            if token not in sql:
                raise AssertionError(f"the maintenance template lost its {token} marker")
            sql = sql.replace(token, text)
        return _ESC_CALL.sub(lambda m: esc(m.group(1)), sql)
