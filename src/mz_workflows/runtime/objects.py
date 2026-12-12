"""Immutable objects in Materialize: reading them by ID, and the rows that record a run's."""

from __future__ import annotations

from typing import Any, LiteralString

import psycopg

from mz_workflows.protocol import wire
from mz_workflows.protocol.models import InvokeResponse
from mz_workflows.protocol.objects import refs

CHUNK = 500


async def object_texts(conn: psycopg.AsyncConnection, oids: list[str]) -> dict[str, str]:
    """The stored bodies of `oids`, as exact JSON text, by ID. An ID with no object is left out."""
    out: dict[str, str] = {}
    for i in range(0, len(oids), CHUNK):
        chunk = oids[i : i + CHUNK]
        cur = await conn.execute(
            f"SELECT oid, body FROM objects WHERE oid IN ({', '.join(['%s'] * len(chunk))})",
            chunk,
        )
        out.update({oid: body for oid, body in await cur.fetchall()})
    return out


async def record_trees(conn: psycopg.AsyncConnection, oids: list[str]) -> dict[str, str]:
    """The stored text of every object of the Histories rooted at `oids`, roots, nodes and leaves, by ID,
    without what the leaves reference. Read a level at a time."""
    out: dict[str, str] = {}
    wanted = set(oids)
    while wanted:
        got = await object_texts(conn, sorted(wanted))
        out.update(got)
        wanted = set()
        for body in got.values():
            obj = wire.loads(body)
            if isinstance(obj, list) and obj and obj[0] in ("history", "node"):
                wanted |= refs(obj) - out.keys()
    return out


async def read_objects(conn: psycopg.AsyncConnection, oids: list[str]) -> dict[str, Any]:
    """The stored objects of `oids`, parsed, by ID."""
    return {oid: wire.loads(body) for oid, body in (await object_texts(conn, oids)).items()}


def emission_refs(res: InvokeResponse) -> set[str]:
    """The object IDs a run's emission references directly: in its output, its scopes' outputs and inputs,
    its calls' arguments, its approvals, its effects' arguments, its children's inputs and its folds'
    records."""
    parts: list[Any] = [res.output, res.folds]
    parts += [[d.output, d.input] for d in res.scopes_done]
    parts += [c.request.args for c in res.calls]
    parts += [[a.show, a.material] for a in res.approvals]
    parts += [e.args for e in res.effects]
    parts += [c.input for c in res.children]
    return refs(parts)


async def unstored(conn: psycopg.AsyncConnection, res: InvokeResponse) -> list[str]:
    """The IDs of the objects `res` reports that are not stored yet. Read before the transaction that
    records the run: a Materialize transaction that writes reads nothing."""
    if not res.objects:
        return []
    return sorted(set(res.objects) - (await object_texts(conn, sorted(res.objects))).keys())


async def record_objects(
    conn: psycopg.AsyncConnection, owner: str, res: InvokeResponse, new: list[str], at: str
) -> None:
    """Writes the objects of `new` that `res` reports, stamped `at`, their edges, and `owner`'s roots: the
    objects its emission references. Only writes, so it runs in the transaction that records the run."""
    for i in range(0, len(new), CHUNK):
        chunk = new[i : i + CHUNK]
        values = ", ".join(["(%s, %s, %s::text::mz_timestamp)"] * len(chunk))
        await conn.execute(
            f"INSERT INTO objects (oid, body, at) VALUES {values}",
            [v for oid in chunk for v in (oid, wire.dumps(res.objects[oid]), at)],
        )
    edges = [(oid, child) for oid in new for child in sorted(refs(res.objects[oid]))]
    roots = sorted(emission_refs(res))
    await _pairs(conn, "object_edges (parent, child)", edges)
    await _pairs(conn, "object_roots (owner, oid)", [(owner, oid) for oid in roots])


async def record_folds(conn: psycopg.AsyncConnection, run_id: str, res: InvokeResponse) -> None:
    """Writes the root of each fold's records `res` reports."""
    rows = [(run_id, fold, ref["$ref"]) for fold, ref in sorted(res.folds.items()) if isinstance(ref, dict)]
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i : i + CHUNK]
        values = ", ".join(["(%s, %s, %s)"] * len(chunk))
        await conn.execute(f"INSERT INTO run_folds (run_id, fold, oid) VALUES {values}", [v for r in chunk for v in r])


async def record_roots(conn: psycopg.AsyncConnection, owner: str, value: Any) -> None:
    """Writes `owner`'s roots: the objects `value`, in wire form, references directly."""
    await _pairs(conn, "object_roots (owner, oid)", [(owner, oid) for oid in sorted(refs(value))])


async def _pairs(conn: psycopg.AsyncConnection, table: LiteralString, rows: list[tuple[str, str]]) -> None:
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i : i + CHUNK]
        values = ", ".join(["(%s, %s)"] * len(chunk))
        await conn.execute(f"INSERT INTO {table} VALUES {values}", [v for r in chunk for v in r])
