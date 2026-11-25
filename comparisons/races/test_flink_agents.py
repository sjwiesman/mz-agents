"""The interleavings of `comparisons/REACTIVITY.md`, run for Apache Flink Agents.

Each test runs one job on a local Flink mini-cluster, with every interleaving
of the scenario on its own key, since keys are processed independently. Python
actions run in an interpreter the JVM embeds, so the service stubs cannot be
patched from this process. The test writes a `sitecustomize.py` into a
temporary directory on `PYTHONPATH`, which replaces the stubs with recorders
in every Python process of the job, and the recorders write to SQLite.

S9 and S10 go through the real `changes()` conversion: a changelog DataStream
of INSERT, UPDATE_BEFORE, UPDATE_AFTER and DELETE rows becomes a Flink table,
as the Postgres CDC connector's would, and back. The connector itself, and
Kafka, are not run. S2c mixes tickets, decisions and changes in one ordered
source, so its changes are messages already converted.

Needs Python 3.10 to 3.12 and Java 11+:

    uv run --no-project --python 3.12 --with flink-agents==0.4.0 --with apache-flink==2.2.0 \
        --with pytest pytest comparisons/races/test_flink_agents.py
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import textwrap
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("flink_agents")
pytest.importorskip("pyflink")

ROOT = Path(__file__).resolve().parents[2]

SITE = """
import asyncio, re, sqlite3, time
DB = {db!r}

def sql(q, *a):
    with sqlite3.connect(DB, timeout=30, isolation_level=None) as c:
        return c.execute(q, a).fetchall()

def record(what, *args):
    for (stmt,) in sql("SELECT stmt FROM hooks WHERE name = ?", f"{{what}}:{{args[0]}}"):
        sql(stmt)
    sql("INSERT INTO calls (what, a, b) VALUES (?, ?, ?)", what, str(args[0]), "|".join(map(str, args[1:])))

try:
    from comparisons.common import services as s
except ImportError:
    s = None

if s is not None:
    async def payment_state(order_id):
        rows = sql("SELECT refunded_cents, open_chargeback FROM payment_state WHERE order_id = ?", order_id)
        return s.PaymentState(order_id, rows[0][0], bool(rows[0][1])) if rows else None
    async def order(order_id):
        return s.Order(order_id, "c", 100_000, None)
    async def limit():
        return 20_000
    async def remedy(ticket, o, p):
        record("model", ticket.order_id)
        asked = re.search(r"refund \\$(\\d+)", ticket.body)
        return s.Remedy("refund", int(asked.group(1)) * 100) if asked else s.Remedy("reply_only")
    def recorder(what):
        async def call(*args):
            record(what, *args)
        return call
    s.db.payment_state, s.db.order, s.db.auto_limit_cents, s.llm.remedy = payment_state, order, limit, remedy
    s.payments.refund, s.payments.reverse_refund = recorder("refund"), recorder("reverse")
    s.mail.send = recorder("mail")
    s.warehouse.hold, s.warehouse.release = recorder("hold"), recorder("release")
    s.perks.grant, s.perks.revoke = recorder("grant"), recorder("revoke")
"""


@pytest.fixture(scope="module")
def db(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    tmp = tmp_path_factory.mktemp("flink")
    path = tmp / "services.db"
    (tmp / "sitecustomize.py").write_text(textwrap.dedent(SITE.format(db=str(path))))
    with sqlite3.connect(path) as c:
        c.execute("CREATE TABLE calls (seq INTEGER PRIMARY KEY, what TEXT, a TEXT, b TEXT)")
        c.execute("CREATE TABLE hooks (name TEXT, stmt TEXT)")
        c.execute("CREATE TABLE payment_state (order_id TEXT PRIMARY KEY, refunded_cents INT, open_chargeback INT)")
    os.environ["PYTHONPATH"] = os.pathsep.join([str(tmp), str(ROOT), os.environ.get("PYTHONPATH", "")])
    # The embedded interpreter is `python` on PATH, which must have pemja and flink-agents.
    os.environ["PATH"] = os.pathsep.join([str(Path(sys.executable).parent), os.environ["PATH"]])
    # Flink Agents' coroutine scheduler needs this on JDK 21 and later.
    flag = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"
    if flag not in os.environ.get("JAVA_TOOL_OPTIONS", ""):
        os.environ["JAVA_TOOL_OPTIONS"] = f"{os.environ.get('JAVA_TOOL_OPTIONS', '')} {flag}".strip()
    yield path


def calls(db: Path, key: str) -> list[tuple[str, str]]:
    with sqlite3.connect(db) as c:
        return [(w, b) for w, b in c.execute("SELECT what, b FROM calls WHERE a = ? ORDER BY seq", (key,))]


def what(db: Path, key: str) -> list[str]:
    return [w for w, _ in calls(db, key)]


def mails(db: Path, customer: str) -> list[str]:
    return [b.split("|")[0] for _, b in calls(db, customer)]


def environment() -> tuple[Any, Any, Any]:
    from flink_agents.api.execution_environment import AgentsExecutionEnvironment
    from pyflink.common import Configuration
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    # One record per Python bundle and no fused Python operators, so a pause in
    # the source does not hold back the records before it.
    config = Configuration()
    config.set_string("python.fn-execution.bundle.size", "1")
    config.set_string("python.operator-chaining.enabled", "false")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    t_env = StreamTableEnvironment.create(env)
    return env, t_env, AgentsExecutionEnvironment.get_execution_environment(env, t_env)


def collect(stream: Any) -> list[Any]:
    with stream.execute_and_collect() as results:
        return list(results)


# --- S2c ---------------------------------------------------------------------


def ticket(order: str, body: str) -> dict:
    return {
        "kind": "ticket",
        "op": "+I",
        "ticket_id": f"t-{order}",
        "order_id": order,
        "customer_id": f"c-{order}",
        "body": body,
    }


def flag(order: str, open_: bool, op: str = "+U") -> dict:
    return {"kind": "payment_state", "op": op, "order_id": order, "refunded_cents": 0, "open_chargeback": open_}


def decision(order: str, approved: bool) -> dict:
    return {"kind": "decision", "op": "+I", "order_id": order, "ticket_id": f"t-{order}", "approved": approved}


def pause(seconds: float) -> dict:
    return {"kind": "pause", "seconds": seconds, "order_id": "-"}


S2C = {
    # I1. Opens before the decision.
    "i1": [flag("i1", True, "+I"), ticket("i1", "refund $50")],
    # I2. Opens while a person is asked, then clears, then the person approves.
    "i2": [
        flag("i2", False, "+I"),
        ticket("i2", "refund $500"),
        flag("i2", True),
        flag("i2", False),
        decision("i2", True),
    ],
    # I3. Commits after the decision, before the refund: the hook on the model call writes it.
    "i3": [flag("i3", False, "+I"), ticket("i3", "refund $50"), flag("i3", True)],
    # I4. Commits during the provider call: the hook on the refund writes it.
    "i4": [flag("i4", False, "+I"), ticket("i4", "refund $50"), flag("i4", True)],
    # I5. Opens after the refund.
    "i5": [flag("i5", False, "+I"), ticket("i5", "refund $50"), flag("i5", True)],
    # I6. Opens after the refund and clears at once.
    "i6": [flag("i6", False, "+I"), ticket("i6", "refund $50"), flag("i6", True), flag("i6", False)],
    # I7. After the refund: open, clear, open.
    "i7": [flag("i7", False, "+I"), ticket("i7", "refund $50"), flag("i7", True), flag("i7", False), flag("i7", True)],
    # A decline, and a request nobody answers.
    "dec": [flag("dec", False, "+I"), ticket("dec", "refund $500"), decision("dec", False)],
    "late": [flag("late", False, "+I"), ticket("late", "refund $500")],
}
HOOKS = {
    "model:i3": "UPDATE payment_state SET open_chargeback = 1 WHERE order_id = 'i3'",
    "refund:i4": "UPDATE payment_state SET open_chargeback = 1 WHERE order_id = 'i4'",
}


@pytest.fixture(scope="module")
def s2c(db: Path) -> list[dict]:
    from pyflink.common import Types

    from comparisons.flink_agents import s2c_chargeback

    with sqlite3.connect(db) as c:
        c.executemany(
            "INSERT INTO payment_state VALUES (?, 0, ?)", [(o, int(m[0]["open_chargeback"])) for o, m in S2C.items()]
        )
        c.executemany("INSERT INTO hooks VALUES (?, ?)", HOOKS.items())
    env, _, agents = environment()
    rows = [m for ms in zip(*[iter_pad(v) for v in S2C.values()], strict=True) for m in ms if m] + [pause(8)]

    # A pause keeps the source open, so the deadline timers fire before the job ends.
    # A lambda, because cloudpickle ships it by value: this module is not importable in the workers.
    hold = lambda m: (time.sleep(m["seconds"]) if m["kind"] == "pause" else None, m)[1]  # noqa: E731
    source = env.from_collection([json.dumps(r) for r in rows], type_info=Types.STRING())
    messages = source.map(lambda r: hold(json.loads(r)), output_type=Types.PICKLED_BYTE_ARRAY())
    messages = messages.filter(lambda m: m["kind"] != "pause")
    return collect(s2c_chargeback.build(agents, messages, timeout_ms=3_000))


def iter_pad(ms: list[dict], n: int = 6) -> list[dict | None]:
    return ms + [None] * (n - len(ms))


def requests(out: list[dict], order: str) -> list[bool]:
    return [r["open"] for r in out if r["order_id"] == order]


def test_i1_opens_before_the_decision(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i1") == []  # The model is not asked.
    assert mails(db, "c-i1") == ["About your order"]


def test_i2_opens_while_asked_then_clears(db: Path, s2c: list[dict]) -> None:
    assert requests(s2c, "i2") == [True, False, True]
    assert what(db, "i2") == ["model", "refund"]
    assert mails(db, "c-i2") == ["About your order", "Your refund"]


def test_i3_commits_after_the_decision_before_the_refund(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i3") == ["model"]
    assert mails(db, "c-i3") == ["About your order"]


def test_i4_commits_during_the_provider_call(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i4") == ["model", "refund", "reverse"]
    assert mails(db, "c-i4") == ["Your refund", "About your refund"]


def test_i5_opens_after_the_refund(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i5") == ["model", "refund", "reverse"]


def test_i6_opens_and_clears_after_the_refund(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i6") == ["model", "refund", "reverse"]  # Reversed: the agent acts on every transition.


def test_i7_open_clear_open_after_the_refund(db: Path, s2c: list[dict]) -> None:
    assert what(db, "i7") == ["model", "refund", "reverse"]


def test_decline_withdraws_the_request(db: Path, s2c: list[dict]) -> None:
    assert requests(s2c, "dec") == [True, False]
    assert what(db, "dec") == ["model"]
    assert mails(db, "c-dec") == ["Your refund was declined"]


def test_deadline_declines_an_unanswered_request(db: Path, s2c: list[dict]) -> None:
    assert requests(s2c, "late") == [True, False]
    assert mails(db, "c-late") == ["Your refund was declined"]


# --- S9 and S10, through the changelog conversion ------------------------------


def changelog(t_env: Any, env: Any, name: str, names: list[str], rows: list[tuple[str, tuple]]) -> None:
    from pyflink.common import Row, Types
    from pyflink.common.types import RowKind

    kinds = {"+I": RowKind.INSERT, "-U": RowKind.UPDATE_BEFORE, "+U": RowKind.UPDATE_AFTER, "-D": RowKind.DELETE}
    data = [Row.of_kind(kinds[op], *values) for op, values in rows]
    stream = env.from_collection(data, type_info=Types.ROW_NAMED(names, [Types.STRING()] * len(names)))
    t_env.create_temporary_view(name, t_env.from_changelog_stream(stream))


S9 = [
    ("+I", ("f1", "c-f1")),  # F1
    ("+I", ("f2", "c-f2")),  # F2: leaves after its hold
    ("-D", ("f2", "c-f2")),
    ("+I", ("f3", "c-f3")),  # F3, F4: leaves before or during its hold, queued behind it
    ("-D", ("f3", "c-f3")),
    ("+I", ("f5", "c-f5")),  # F5, F7: recalled again with an equal row
    ("-D", ("f5", "c-f5")),
    ("+I", ("f5", "c-f5")),
    ("+I", ("f6", "c-f6")),  # F6: deleted and inserted with no time between
    ("-D", ("f6", "c-f6")),
    ("+I", ("f6", "c-f6")),
]


@pytest.fixture(scope="module")
def s9(db: Path, s2c: list[dict]) -> list[dict]:
    from comparisons.flink_agents import s9_recall_hold
    from comparisons.flink_agents.app import changes

    env, t_env, agents = environment()
    changelog(t_env, env, "recalled_orders", ["order_id", "customer_id"], S9)
    return collect(s9_recall_hold.build(agents, changes(t_env, "recalled_orders", "recall")))


def test_f1_members_join(db: Path, s9: list[dict]) -> None:
    assert what(db, "f1") == ["hold"]
    assert mails(db, "c-f1") == ["Your order is on hold"]


def test_f2_member_leaves_after_its_hold(db: Path, s9: list[dict]) -> None:
    assert what(db, "f2") == ["hold", "release"]


def test_f3_member_leaves_before_its_hold_is_sent(db: Path, s9: list[dict]) -> None:
    assert what(db, "f3") == ["hold", "release"]


def test_f5_recalled_again(db: Path, s9: list[dict]) -> None:
    assert calls(db, "f5") == [("hold", "hold:f5:1"), ("release", "release:f5:1"), ("hold", "hold:f5:2")]
    assert len(mails(db, "c-f5")) == 2


def test_f6_delete_and_insert_with_no_time_between(db: Path, s9: list[dict]) -> None:
    assert what(db, "f6") == ["hold", "release", "hold"]


S10 = [
    ("+I", ("e1", "gold")),  # E1 to E3, and E6
    ("-U", ("e1", "gold")),
    ("+U", ("e1", "standard")),
    ("-U", ("e1", "standard")),
    ("+U", ("e1", "gold")),
    ("-U", ("e1", "gold")),
    ("+U", ("e1", "standard")),
    ("-U", ("e1", "standard")),
    ("+U", ("e1", "gold")),
    ("+I", ("e4", "gold")),  # E4: gold, standard, gold with no time between
    ("-U", ("e4", "gold")),
    ("+U", ("e4", "standard")),
    ("-U", ("e4", "standard")),
    ("+U", ("e4", "gold")),
]


@pytest.fixture(scope="module")
def s10(db: Path, s9: list[dict]) -> list[dict]:
    from comparisons.flink_agents import s10_gold_perk
    from comparisons.flink_agents.app import changes

    env, t_env, agents = environment()
    changelog(t_env, env, "customers", ["customer_id", "tier"], S10)
    return collect(s10_gold_perk.build(agents, changes(t_env, "customers", "tier")))


def test_e1_to_e3_and_e6_three_gold_periods(db: Path, s10: list[dict]) -> None:
    assert what(db, "e1") == ["grant", "revoke", "grant", "revoke", "grant"]


def test_e4_gold_standard_gold_with_no_time_between(db: Path, s10: list[dict]) -> None:
    assert what(db, "e4") == ["grant", "revoke", "grant"]
