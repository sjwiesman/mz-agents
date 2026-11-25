"""S2 with change data capture: one agent per order, fed tickets, reviewer
decisions, deadlines and the changelog of `payment_state`.

The agent is keyed by `order_id`, so the payments team's changes to the order
and every message about its tickets share one queue, and short-term memory
holds the order's last known chargeback flag and each ticket's case. Nothing
waits inside an action: a case is a record in memory that each message
advances, and the approval request is an output row that a later row
withdraws.

Flink Agents has no timers. The four-hour deadline is a `KeyedProcessFunction`
beside the agent, keyed by ticket, whose timer emits a `deadline` message into
the agent's input. It cannot see when the agent asks the person, because the
agent's output cannot feed its own input without a topic, so the four hours
count from the ticket's arrival, not from the request.

The flag in memory is as fresh as the pipeline. The refund re-reads it, and a
chargeback that commits during or after the refund arrives later through the
feed and reverses it. Nothing in the framework withdraws or undoes anything:
every branch below is the author's.
"""

from __future__ import annotations

from typing import Any

from pyflink.common import Row, Types
from pyflink.datastream import DataStream, KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor

from comparisons.common.services import Ticket, db, llm, mail, payments
from comparisons.flink_agents.app import cdc_table, changes, environment, kafka_table, run
from flink_agents.api.agents.agent import Agent
from flink_agents.api.core_options import AgentExecutionOptions, ShortTermMemoryTtlUpdate
from flink_agents.api.decorators import action
from flink_agents.api.events.event import Event, OutputEvent
from flink_agents.api.events.event_type import EventType
from flink_agents.api.runner_context import RunnerContext

APPROVAL_TIMEOUT_MS = 4 * 60 * 60 * 1000
# The watch after a refund is the memory TTL: an order untouched for 120 days
# is forgotten, and a later chargeback no longer reverses its refund.
MEMORY_TTL_MS = 120 * 24 * 60 * 60 * 1000
CLOSED = ("done", "reversed")


class Deadlines(KeyedProcessFunction):
    """Keyed by ticket: one processing-time timer, which emits a `deadline`
    message for the agent. Its state is the order to route the message to."""

    def __init__(self, timeout_ms: int) -> None:
        self.timeout_ms = timeout_ms

    def open(self, runtime_context: Any) -> None:
        self.order = runtime_context.get_state(ValueStateDescriptor("order", Types.STRING()))

    def process_element(self, msg: dict, ctx: KeyedProcessFunction.Context) -> None:
        self.order.update(msg["order_id"])
        ctx.timer_service().register_processing_time_timer(
            ctx.timer_service().current_processing_time() + self.timeout_ms
        )

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        yield {"kind": "deadline", "order_id": self.order.value(), "ticket_id": ctx.get_current_key()}


async def remedy(ticket: Ticket) -> dict:
    order, payment = await db.order(ticket.order_id), await db.payment_state(ticket.order_id)
    r = await llm.remedy(ticket, order, payment)
    return {"kind": r.kind, "amount_cents": r.amount_cents, "limit": await db.auto_limit_cents()}


async def refund_unless_chargeback(order_id: str, amount_cents: int, key: str) -> bool:
    """Re-read the flag right before paying out: memory is as stale as the feed."""
    state = await db.payment_state(order_id)
    if state is not None and state.open_chargeback:
        return False
    await payments.refund(order_id, amount_cents, key)
    return True


class ChargebackAgent(Agent):
    @action(EventType.InputEvent)
    @staticmethod
    async def on_message(event: Event, ctx: RunnerContext) -> None:
        msg, memory = event.input, ctx.short_term_memory
        if msg["kind"] == "payment_state":
            memory.set("chargeback", msg["op"] != "-D" and bool(msg["open_chargeback"]))
            for ticket_id in memory.get("open") or []:
                await advance(ctx, memory.get(f"case_{ticket_id}"))
            return
        if msg["kind"] == "ticket":
            ticket = {k: msg[k] for k in ("ticket_id", "order_id", "customer_id", "body")}
            case = {"ticket": ticket, "stage": "new", "approved": False, "told": False}
            memory.set("open", [*(memory.get("open") or []), ticket["ticket_id"]])
        else:
            case = memory.get(f"case_{msg['ticket_id']}")
            if (
                case is None
                or case["stage"] not in ("asked", "held")
                or case["approved"]
                or not case.get("needs_approval")
            ):
                return  # A late answer or deadline: no request is open.
            if msg["kind"] == "decision" and msg["approved"]:
                case["approved"] = True
            else:
                if case["stage"] == "asked":
                    request(ctx, case, open=False)
                await send(ctx, case, "Your refund was declined", "No reviewer approved the refund.")
                case["stage"] = "done"
        await advance(ctx, case)


async def advance(ctx: RunnerContext, case: dict) -> None:
    t, memory = case["ticket"], ctx.short_term_memory
    if case["stage"] == "refunded" and memory.get("chargeback"):
        await ctx.durable_execute_async(
            run, payments.reverse_refund, t["order_id"], case["amount_cents"], f"reverse:{t['ticket_id']}"
        )
        await send(ctx, case, "About your refund", "A chargeback was opened, so we reversed our refund.")
        case["stage"] = "reversed"
    while case["stage"] not in ("refunded", *CLOSED):
        if memory.get("chargeback"):
            if case["stage"] == "asked":
                request(ctx, case, open=False)
            if not case["told"]:
                await send(ctx, case, "About your order", "A chargeback is in progress, so we cannot refund now.")
                case["told"] = True
            case["stage"] = "held"
            break
        if "amount_cents" not in case:
            r = await ctx.durable_execute_async(run, remedy, Ticket(**t))
            if r["kind"] != "refund":
                await send(ctx, case, "About your order", "We have replied to your ticket.")
                case["stage"] = "done"
                break
            case["amount_cents"], case["needs_approval"] = r["amount_cents"], r["amount_cents"] > r["limit"]
        if case["needs_approval"] and not case["approved"]:
            if case["stage"] != "asked":
                request(ctx, case, open=True)
                case["stage"] = "asked"
            break
        key = f"refund:{t['ticket_id']}"
        if not await ctx.durable_execute_async(run, refund_unless_chargeback, t["order_id"], case["amount_cents"], key):
            memory.set("chargeback", True)  # The feed will say so too, later.
            continue
        await send(ctx, case, "Your refund", f"We refunded {case['amount_cents']} cents.")
        case["stage"] = "refunded"
    memory.set(f"case_{t['ticket_id']}", case)
    if case["stage"] in CLOSED:
        memory.set("open", [i for i in memory.get("open") if i != t["ticket_id"]])


def request(ctx: RunnerContext, case: dict, open: bool) -> None:
    """The reviewer queue is an upsert sink keyed by ticket. `open=False` withdraws."""
    t = case["ticket"]
    ctx.send_event(
        OutputEvent(
            output={
                "ticket_id": t["ticket_id"],
                "order_id": t["order_id"],
                "amount_cents": case["amount_cents"],
                "open": open,
            }
        )
    )


async def send(ctx: RunnerContext, case: dict, subject: str, body: str) -> None:
    # Durable: a recovered action does not send it again once its outcome is
    # saved. A crash between the send and the save sends it twice.
    await ctx.durable_execute_async(run, mail.send, case["ticket"]["customer_id"], subject, body)


def build(agents: Any, messages: DataStream, timeout_ms: int = APPROVAL_TIMEOUT_MS) -> DataStream:
    """`messages` holds tickets, reviewer decisions and `payment_state` changes."""
    deadlines = (
        messages.filter(lambda m: m["kind"] == "ticket")
        .key_by(lambda m: m["ticket_id"], key_type=Types.STRING())
        .process(Deadlines(timeout_ms), output_type=Types.PICKLED_BYTE_ARRAY())
    )
    agents.get_config().set(AgentExecutionOptions.SHORT_TERM_MEMORY_STATE_TTL_MS, MEMORY_TTL_MS)
    agents.get_config().set(
        AgentExecutionOptions.SHORT_TERM_MEMORY_STATE_TTL_UPDATE_TYPE, ShortTermMemoryTtlUpdate.ON_CREATE_AND_WRITE
    )
    return (
        agents.from_datastream(messages.union(deadlines), key_selector=lambda m: m["order_id"])
        .apply(ChargebackAgent())
        .to_datastream()
    )


def main(pg: dict[str, str], kafka: str) -> None:
    env, t_env, agents = environment(kafka)
    cdc_table(t_env, "payment_state", "order_id STRING, refunded_cents INT, open_chargeback BOOLEAN", "order_id", pg)
    kafka_table(t_env, "tickets", "ticket_id STRING, order_id STRING, customer_id STRING, body STRING", kafka)
    kafka_table(t_env, "decisions", "order_id STRING, ticket_id STRING, approved BOOLEAN", kafka)
    kafka_table(
        t_env,
        "approval_requests",
        "ticket_id STRING, order_id STRING, amount_cents INT, `open` BOOLEAN",
        kafka,
        key="ticket_id",
    )
    messages = changes(t_env, "tickets", "ticket").union(
        changes(t_env, "decisions", "decision"), changes(t_env, "payment_state", "payment_state")
    )
    row = Types.ROW_NAMED(
        ["ticket_id", "order_id", "amount_cents", "open"],
        [Types.STRING(), Types.STRING(), Types.INT(), Types.BOOLEAN()],
    )
    requests = build(agents, messages).map(lambda r: Row(**r), output_type=row)
    statements = t_env.create_statement_set()
    statements.add_insert("approval_requests", t_env.from_data_stream(requests))
    statements.attach_as_datastream()
    env.execute("s2c_chargeback")
