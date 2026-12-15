"""One live reservation stream and independent workflow evaluators over the prefix resolver."""

import json
from dataclasses import asdict, dataclass
from uuid import uuid4

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from websockets.asyncio.server import ServerConnection

from mz_workflows import App, FinalPage, Function
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime import graph
from mz_workflows.runtime.accounting import allocate
from mz_workflows.runtime.evidence import FinalProof, Proof, node_key
from mz_workflows.runtime.graph import header, one
from mz_workflows.runtime.prefix import Key, Proposal, append
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.policy import integer
from mz_workflows.sdk.spans import SPAN


def finalize(fn: Function, job: graph.Work, root: Proof, pin: int) -> Proposal:
    """Bind a complete return to the runtime's driver identities in one blind ticket."""
    assert fn.final and root.result is not None
    if isinstance(fn.final, FinalPage):
        assert fn.element and job.args
        page = json.loads(job.args).get(fn.final.items)
        if not isinstance(page, list) or not 1 <= len(page) <= fn.final.limit:
            raise ProtocolError("expected a nonempty bounded final page")
        keys = [item.get(fn.final.key) if isinstance(item, dict) else None for item in page]
        if any(not isinstance(k, str) or not k for k in keys) or len(set(keys)) != len(keys):
            raise ProtocolError("expected distinct nonempty text identities")
        # The typed page must preserve the order of the pinned JSON records.
        (driver,) = fn.arguments(job.args)
        if keys != [getattr(item, fn.final.key) for item in getattr(driver, fn.final.items)]:
            raise ProtocolError("driver changed final identities")
        results = fn.result.validate_json(root.result, strict=True)
        if len(results) != len(keys):
            raise ProtocolError("expected one final value per input")
        values = [encode(fn.element, result) for result in results]
    else:
        keys, values = [job.key], [root.result]

    reads: set[Key] = set()
    for _, source, key, _, blocked in root.reads:
        if blocked:
            raise ProtocolError("blocked final input")
        if source.startswith("@"):
            # A pending or absent output can publish before this ticket.
            reads.add(("final", f"{source[1:]}:{key}"))
        else:
            reads.add(("input", f"{len(source)}:{source}{key}"))
            reads.add(("blocked", source))
    condition = {}
    if isinstance(root, FinalProof) and (pending := root.pending) is not None:
        condition = dict(
            status="pending",
            request=job.args,
            source=pending.source,
            accept=pending.accept,
            release=dict(pending.release),
        )
    writes = {
        ("final", f"{fn.name}:{key}"): json.dumps(
            dict(workflow=fn.name, owner=job.owner, key=key, encoded=value, **condition), separators=(",", ":")
        )
        for key, value in zip(keys, values, strict=True)
    }
    return Proposal(uuid4().hex, pin, writes, frozenset(reads), bind=frozenset(writes))


async def evaluate(db: AsyncConnection, socket: ServerConnection, app: App, owner: str) -> Proposal | None:
    """The driver, dynamic row fetches, receipts and closed prefix share one pin."""
    await db.execute("BEGIN READ ONLY")
    try:
        work = await graph.graph_work(db, socket, app, owner)
        if not work:
            return None
        job, proofs = work
        prefix = await one(db, "SELECT epoch FROM closed_prefix")
        assert prefix and proofs
        fn = app.functions[job.workflow]
        # A blocked final root uses ordinary graph suspension. A complete
        # return bypasses the graph so no provisional value is readable.
        if fn.final and proofs[-1].result is not None:
            root = proofs[-1]
            assert isinstance(root, FinalProof)
            proposal = finalize(fn, job, root, prefix[0])
            if not fn.allocation:
                return proposal
            outcome = await allocate(db, app, fn, root, proposal)
            if isinstance(outcome, Proposal):
                return outcome
            proofs = [outcome]
        ticket = uuid4().hex
        nodes = []
        reads: set[Key] = {("proof", owner)}
        for p in proofs:
            reads.update(("resource", d.resource) for d in p.declarations)
            reads.update(("resource", q.fingerprint) for q in p.observations)
            nodes.append(
                {
                    **vars(p),
                    "key": node_key(owner, p.fn, p.args),
                    "owner": owner,
                    "recorded_at_seq": job.seq,
                    "observations": [q._asdict() for q in p.observations],
                    "declarations": [d._asdict() for d in p.declarations],
                    "children": sorted(p.children.items()),
                    "span": header(owner, p) if p.fn == SPAN else None,
                }
            )
        # All new evidence shares one write key, regardless of tree size.
        # Standalone child results read the root version without advancing it.
        writes = {("nodes", ticket): json.dumps(nodes, separators=(",", ":"))}
        root = proofs[-1]
        if root.fn == job.workflow:
            reads.remove(("proof", owner))
            writes["proof", owner] = json.dumps(
                dict(eid=root.eid, workflow=job.workflow, key=job.key, departed=job.action == "withdraw")
            )
        return Proposal(ticket, prefix[0], writes, frozenset(reads))
    finally:
        await db.execute("ROLLBACK")


async def sample(db: AsyncConnection, socket: ServerConnection, app: App, key: str) -> Proposal | None:
    """Read after pinning the exact applied units. Never reuse a memoized observation."""
    row = await one(
        db,
        """
        SELECT epoch, provider, partition_key, units
        FROM samples CROSS JOIN closed_prefix WHERE k=%s
    """,
        key,
    )
    if not row:
        return None
    pin, name, partition, units = row
    provider = app.observables[name]
    ticket = uuid4().hex
    query = pb.Query(name=name, args=encode(provider.args, (partition,)))
    frame = pb.Frame(id=ticket, observe=pb.Observe(query=query, fingerprint=key, generation=pin))
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    # An unavailable or malformed balance cannot settle anything or
    # justify a refusal. The view retries after the provider's TTL.
    writes = {("limit", key): "null"}
    if outcome.HasField("result"):
        try:
            quantity = integer(provider.result.validate_json(outcome.result, strict=True))
        except ValueError:
            return Proposal(ticket, pin, writes)
        writes["limit", key] = json.dumps([quantity, 1])
        writes["sample", key] = str(pin)
        if units:
            writes["quota", key] = json.dumps([-int(units), None])
    return Proposal(ticket, pin, writes)


async def reserve(db: AsyncConnection, owner: str, resource: str) -> Proposal | None:
    """All eligibility, quotes, prior receipts and capacity come from one SQL read."""
    async with db.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT r.*,epoch FROM ready r,closed_prefix WHERE owner=%s AND resource=%s", (owner, resource)
        )
        row = await cur.fetchone()
    if not row:
        return None
    seen = row.pop("epoch")
    op = uuid4().hex
    writes = {("resource", resource): op}
    for key, debit in row.pop("debits").items():
        writes["quota", key] = json.dumps(debit)
    reads = {("proof", owner)}
    on_short = {}
    guards = row.pop("guards")
    row.pop("prior_allocation")
    if row["allocation"] is not None:
        if not guards or not any(scope == "quota" for scope, _ in writes):
            raise ValueError("incomplete local authorization")
        reads.update((scope, k) for scope, k in guards)
        for scope, k in writes:
            if scope == "quota":
                reads.add(("limit", k))
        # Only the runtime proposes a local settlement. Its operation ID
        # matches the ticket. A shortage substitutes a refusal in SQL.
        result = row["target"] if row["allocation"] else "null"
        writes["settle", op] = json.dumps({"status": "result", "result": result, "units": 0})
    else:
        del row["allocation"]
    writes["reserve", op] = json.dumps(row)
    if ("settle", op) in writes:
        # A refusal advances ownership and records the attempted target.
        # It never changes capacity or displaces the last confirmed receipt.
        on_short = {
            ("resource", resource): op,
            ("reserve", op): writes["reserve", op],
            ("settle", op): json.dumps({"status": "refusal", "refusal": "insufficient capacity", "units": 0}),
        }
    return Proposal(op, seen, writes, frozenset(reads - writes.keys()), on_short=on_short)


@dataclass(frozen=True)
class Reply:
    operation: str
    resource: str
    epoch: int
    status: str
    units: int
    result: str | None = None
    refusal: str | None = None


async def deliver(db: AsyncConnection, socket: ServerConnection, app: App, operation: str) -> Reply | None:
    """Only the single reservation subscriber may send. This read authorizes the call."""
    async with db.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM delivery WHERE operation=%s", (operation,))
        row = await cur.fetchone()
    if not row:
        return None
    if not row["authorized"]:
        return Reply(operation, row["resource"], row["epoch"], "skipped", 0)
    if row["local_value"] is not None:
        return Reply(operation, row["resource"], row["epoch"], "result", 0, result=row["local_value"])
    if row["kind"] == "observe":
        query = pb.Query(name=row["action"], args=row["target"])
        frame = pb.Frame(
            id=operation, observe=pb.Observe(query=query, fingerprint=row["resource"], generation=row["epoch"])
        )
        schema = app.observables[row["action"]].result
    else:
        request = pb.Act(
            operation=operation,
            owner=row["owner"],
            action=row["action"],
            key=row["subkey"],
            target=row["target"],
            previous=row["previous"],
            receipt=row["receipt"],
        )
        frame = pb.Frame(id=operation, act=request)
        action = app.actions[row["action"]]
        schema = action.outcome(row["target"] is None)
    await socket.send(frame.SerializeToString())
    outcome = decode(await socket.recv(), "outcome", pin=frame).outcome
    status = outcome.WhichOneof("status")
    limit = row["max_usage"]
    units = outcome.usage if outcome.HasField("usage") else (limit if limit is not None else 1)
    if units < 0 or (limit is not None and units > limit):
        raise ProtocolError("provider exceeded its declared reservation")
    if status == "refusal":
        return Reply(operation, row["resource"], row["epoch"], status, units, refusal=outcome.refusal)
    if status != "result":
        raise ProtocolError("the experiment requires a definitive provider response")
    receipt = encode(schema, schema.validate_json(outcome.result, strict=True))
    return Reply(operation, row["resource"], row["epoch"], status, units, result=receipt)


def settle(answer: Reply) -> Proposal:
    """An open reservation exclusively owns its resource until this reply wins.

    Its native epoch is the pin. A duplicate conflicts even if maintenance
    has already collected the old operation. No provider call is repeated.
    """
    writes = {
        ("resource", answer.resource): answer.operation,
        ("settle", answer.operation): json.dumps(asdict(answer)),
    }
    return Proposal(uuid4().hex, answer.epoch, writes)


async def checkpoint(db: AsyncConnection) -> int:
    """One maintainer. Copy an indexed image and marker in the same insert."""
    # Pin the image and its marker together. Writers can advance the tail
    # between this read and publication. The copy never rereads its source.
    image = await db.execute("""
        SELECT p.epoch, i.ticket, i.epoch, i.scope, i.k, i.val
        FROM closed_prefix p, checkpoint_cut h, (
            SELECT * FROM checkpoint_image
            UNION ALL SELECT NULL::text, NULL::bigint, NULL::text, NULL::text, NULL::text
        ) i
        WHERE p.epoch > h.cut
    """)
    return await append(db, "checkpoints", await image.fetchall())
