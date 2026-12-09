"""What a scenario costs the engine as it grows: rows written per unit of work, and what stays resident."""

from __future__ import annotations

import io
import itertools
import time
from collections.abc import Iterator
from datetime import timedelta

import pytest
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from comparisons.common.services import Invoice, InvoicePage, ModelTurn
from comparisons.mz_workflows import s1_refund as s1, s5_agent_loop as s5, s6_statement as s6
from mz_workflows import Ctx, Workflow, view
from mz_workflows.runtime.sqltext import trusted
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

MESSAGES = 50
WINDOW = 10  # Messages averaged at each end, so one extra run in either window cannot decide the test.


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        s5.chat, actions=[s1.send_mail], observables=[s5.chat_turn, s5.track_shipment], views=[s1.orders]
    ) as s:
        s.observable(s5.chat_turn).returns(ModelTurn(answer="You are welcome."))
        yield s


def intent_rows(sim: Simulation, case_id: str) -> int:
    ((n,),) = sim._query(
        "SELECT count(*) FROM intents i JOIN runs r USING (run_id) WHERE r.workflow = %s AND r.case_id = %s",
        [s5.chat.name, case_id],
    )
    return n


def test_s5_rows_flat(sim: Simulation) -> None:
    """Each message of a conversation writes as many intent rows as any other: a
    turn reads one seal for the turns before it, not one per turn. The mean over
    the last messages stays within 10% of the mean over the first, after the
    first message, which also starts the case."""
    sim.start(s5.chat, "flat", s5.Conversation(customer_id="k-flat"))
    sim.settle()
    rows = [intent_rows(sim, "flat")]
    for i in range(MESSAGES):
        sim.send(s5.chat, "flat", "message", {"text": f"Thanks, {i}"})
        sim.settle()
        rows.append(intent_rows(sim, "flat"))
    per_message = [b - a for a, b in itertools.pairwise(rows)]
    first = sum(per_message[1 : WINDOW + 1]) / WINDOW
    last = sum(per_message[-WINDOW:]) / WINDOW
    assert abs(last - first) <= 0.1 * first, per_message
    assert len(sim.observable(s5.chat_turn).calls()) == MESSAGES  # Every turn answered once.


PAGES = 200


def statement_page(customer_id: str, cursor: str | None) -> InvoicePage:
    n = 0 if cursor is None else int(cursor)
    return InvoicePage(
        invoices=[Invoice(invoice_id=f"i{n}", currency="USD" if n % 2 else "EUR", total_cents=100)],
        next_cursor=None if n + 1 == PAGES else str(n + 1),
    )


# Four fixed reads, plus a result read and a scope row for each page a run replays since the newest
# checkpoint. Without checkpoints a run late in the statement writes hundreds.
ROWS_PER_RUN = 25

PHASE_8_SECONDS = 106.0  # s6_200_pages_seconds measured at phase 8.


@pytest.fixture(scope="module")
def statement() -> dict:
    """S6 over 200 pages: its runs, intent rows (in all and per run, in run order) and seconds from its
    first run to its last."""
    with Simulation(s6.wf, actions=[s1.send_mail], observables=[s6.list_page]) as sim:
        sim.observable(s6.list_page).returns(statement_page)
        sim.start(s6.wf, "linear:2026-10", s6.StatementRequest(customer_id="linear", month="2026-10"))
        sim.settle(timedelta(hours=1))
        result = sim.result(s6.wf, "linear:2026-10")
        half = 100 * PAGES // 2
        assert result is not None and result.output == {"pages": PAGES, "totals_cents": {"EUR": half, "USD": half}}
        ((runs, first, last),) = sim._query(
            "SELECT count(*), min(at)::text::bigint, max(at)::text::bigint FROM runs "
            "WHERE workflow = %s AND case_id = %s",
            [s6.wf.name, "linear:2026-10"],
        )
        per_run = [
            n
            for (n,) in sim._query(
                "SELECT count(*) FROM intents i JOIN runs r USING (run_id) WHERE r.workflow = %s AND r.case_id = %s "
                "GROUP BY r.run_id, r.at ORDER BY r.at",
                [s6.wf.name, "linear:2026-10"],
            )
        ]
        return {
            "runs": runs,
            "rows": sum(per_run),
            "per_run": per_run,
            "seconds": (last - first) / 1000,
            "fetched": len(sim.observable(s6.list_page).calls()),
        }


def test_s6_linear(statement: dict) -> None:
    """A statement of 200 pages costs about one run per page, and each run writes
    at most `ROWS_PER_RUN` intent rows whatever page it is on: a run reads the
    newest checkpoint and replays the pages after it, not every page before it.
    How many pages it replays depends on how far sealing lags the runs, so the
    bound leaves room for a lag of several pages. Each page is fetched once. The
    statement's time is not checked here: in the full suite it took twice as
    long as alone."""
    summary = {k: v for k, v in statement.items() if k != "per_run"}
    assert statement["runs"] <= PAGES + 5, summary
    assert max(statement["per_run"]) <= ROWS_PER_RUN, (summary, statement["per_run"])
    assert statement["fetched"] == PAGES, summary


@pytest.mark.xfail(
    strict=True,
    reason="missed: about 90 s against 26.5 s. An inline page still costs about 0.4 s, "
    "a fresh read of `current` and two commits, see docs/sql-deltas.md D19",
)
def test_eager_calls_cut_hops(statement: dict) -> None:
    """The runtime answers a run's new observation inline and runs the case
    again at once, so 200 pages take under a quarter of the phase 8 time."""
    assert statement["seconds"] < 0.25 * PHASE_8_SECONDS, statement


class Item(BaseModel):
    price: int


items = view("shop.items", key="item_id", row=Item)
order = Workflow("order")


@order.run
async def place(ctx: Ctx, inp: dict) -> int:
    item = ctx.rows(items)[inp["item_id"]]
    if inp["wait"]:
        await ctx.signal("go")
    return ctx.end(item.price)


WAITING = 100
WARM = 200
MORE = 1_000
RETENTION = timedelta(seconds=1)


def resident(sim: Simulation) -> tuple[int, int]:
    """The COPY text bytes of every engine table but the archive, and the keys in `current`."""
    tables = [
        t
        for (t,) in sim._query(
            "SELECT t.name FROM mz_tables t JOIN mz_schemas s ON s.id = t.schema_id "
            "JOIN mz_databases d ON d.id = s.database_id "
            "WHERE s.name = 'agents' AND d.name = current_database() AND t.name NOT LIKE 'archive_%'"
        )
    ]
    size = 0
    for t in tables:
        buf = io.BytesIO()
        with sim._lock, sim.conn.cursor().copy(trusted(f"COPY (SELECT * FROM agents.{t}) TO STDOUT")) as copy:
            for chunk in copy:
                buf.write(chunk)
        size += buf.tell()
    ((keys,),) = sim._query("SELECT count(*) FROM current")
    return size, keys


def finish(sim: Simulation, first: int, n: int) -> None:
    """Starts `n` cases that finish at once, each reading its own item, and archives them."""
    ids = [f"f-{i}" for i in range(first, first + n)]
    rows = ", ".join(["(%s, %s)"] * n)
    sim._sql(f"INSERT INTO shop.items (item_id, price) VALUES {rows}", [v for i in ids for v in (i, Jsonb(1))])
    starts = ", ".join(["(%s, %s, 'start', %s, now())"] * n)
    sim._sql(
        f"INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES {starts}",
        [v for i in ids for v in (order.name, i, Jsonb({"item_id": i, "wait": False}))],
    )
    sim.settle(timedelta(minutes=10))
    ((done,),) = sim._query("SELECT count(*) FROM finished WHERE case_id = ANY(%s::text[])", [ids])
    assert done == n
    time.sleep(RETENTION.total_seconds() * 1.5)
    sim.maintain()


def test_resident_bytes_flat() -> None:
    """Finished cases leave the engine's hot tables once they are `retention` old,
    and a user relation's rows are keys of `current` only while a live run reads
    them. So 1,000 more finished cases, each reading its own row, leave the
    resident engine bytes and keys within 5% of what the live cases hold."""
    with Simulation(order, views=[items], retention=RETENTION) as sim:
        for i in range(WAITING):
            sim.table(items).insert({"item_id": f"w-{i}", "price": 1})
            sim.start(order, f"w-{i}", {"item_id": f"w-{i}", "wait": True})
        finish(sim, 0, WARM)
        before = resident(sim)
        finish(sim, WARM, MORE)
        after = resident(sim)
        assert after[0] < 1.05 * before[0], (before, after)
        assert after[1] < 1.05 * before[1], (before, after)
        ((archived,),) = sim._query("SELECT count(DISTINCT case_id) FROM archive_runs")
        assert archived == WARM + MORE
        ((waiting,),) = sim._query("SELECT count(*) FROM latest WHERE status = 'pending'")
        assert waiting == WAITING
