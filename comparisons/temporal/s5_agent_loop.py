"""S5. A chat agent loop with tools.

One long-lived workflow per conversation, id ``chat:{conversation_id}``. The
chat frontend delivers each user message with signal-with-start, so the first
message creates the workflow and later ones queue on it:

    await client.start_workflow(
        ConversationWorkflow.run, ConversationState(conversation_id, customer_id),
        id=f"chat:{conversation_id}", task_queue=TASK_QUEUE,
        start_signal="user_message", start_signal_args=[UserMessage(message_id, text)],
    )

Every model call and tool call is an activity, so its result is in history and
replay after a crash reuses it instead of calling again.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from temporalio import activity, workflow

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import ChatMessage, ModelTurn, carrier, db, llm
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import MODEL, SHORT

MAX_TURNS = 8
SEEN_IDS_KEPT = 500


@dataclass
class UserMessage:
    message_id: str
    text: str


@dataclass
class ConversationState:
    """Everything carried across continue-as-new."""

    conversation_id: str
    customer_id: str
    history: list[ChatMessage] = field(default_factory=list)
    pending: list[UserMessage] = field(default_factory=list)
    seen_message_ids: list[str] = field(default_factory=list)


@activity.defn
async def chat_turn(history: list[ChatMessage]) -> ModelTurn:
    return await llm.chat(history)


@activity.defn
async def lookup_order(order_id: str) -> str:
    order = await db.order(order_id)
    return repr(order) if order is not None else f"no order {order_id}"


@activity.defn
async def track_shipment(tracking_no: str) -> str:
    return await carrier.track(tracking_no)


TOOLS = {"lookup_order": lookup_order, "track_shipment": track_shipment}


@workflow.defn
class ConversationWorkflow:
    @workflow.init
    def __init__(self, state: ConversationState) -> None:
        # Taking the input here means signal handlers, which can run before
        # run() on signal-with-start, already see the state.
        self._state = state

    @workflow.run
    async def run(self, state: ConversationState) -> None:
        state = self._state  # the instance the signal handler mutates
        while True:
            await workflow.wait_condition(
                lambda: bool(state.pending) or workflow.info().is_continue_as_new_suggested()
            )
            if workflow.info().is_continue_as_new_suggested() and not state.pending:
                # Every model call stores the whole history as activity input,
                # so history grows quadratically with conversation length. A
                # fresh run starts from the carried state only. A signal that
                # lands while this run closes makes the server reject the close,
                # and the run replays with it delivered, so none is dropped.
                await workflow.wait_condition(workflow.all_handlers_finished)
                workflow.continue_as_new(state)
            msg = state.pending.pop(0)
            await self._answer(state, msg)

    async def _answer(self, state: ConversationState, msg: UserMessage) -> None:
        state.history.append(ChatMessage("user", msg.text))
        reply = "Sorry, I could not finish that. A person will follow up."
        for _ in range(MAX_TURNS):
            turn = await workflow.execute_activity(chat_turn, state.history, **MODEL)
            if turn.answer is not None:
                reply = turn.answer
                break
            if turn.tool is None or turn.tool not in TOOLS:
                state.history.append(ChatMessage("tool", f"unknown tool {turn.tool}"))
                continue
            result = await workflow.execute_activity(TOOLS[turn.tool], turn.tool_arg or "", **SHORT)
            state.history.append(ChatMessage("tool", f"{turn.tool}({turn.tool_arg}) -> {result}"))
        state.history.append(ChatMessage("assistant", reply))
        await workflow.execute_activity(
            acts.send_email, args=[state.customer_id, "Re: your conversation", reply], **SHORT
        )

    @workflow.signal
    def user_message(self, msg: UserMessage) -> None:
        # A frontend that retries after a timeout resends the signal, so
        # dedupe by the message id it assigns. Only recent ids are kept.
        seen = self._state.seen_message_ids
        if msg.message_id in seen:
            return
        seen.append(msg.message_id)
        del seen[:-SEEN_IDS_KEPT]
        self._state.pending.append(msg)

    @workflow.query
    def transcript(self) -> list[ChatMessage]:
        return list(self._state.history)


ACTIVITIES = [chat_turn, lookup_order, track_shipment]
