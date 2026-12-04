"""A support conversation on `mz_workflows.agents`, showing what each message costs and what the model may read.

python -m examples.agents.assistant.demo [--keep]
"""

from __future__ import annotations

from examples.agents.assistant import app
from examples.harness import Demo, main, running_demo

WAIT = 120

SETUP = """
CREATE SCHEMA support;
CREATE TABLE support.orders (order_id text, customer_id text, status text, tracking_no text);
INSERT INTO support.orders VALUES
    ('o-1', 'cust-1', 'shipped', 'T-100'),
    ('o-2', 'cust-1', 'lost', 'T-200'),
    ('o-9', 'cust-9', 'shipped', 'T-SECRET');
"""


async def say_and_wait(demo: Demo, text: str, turn: int) -> int:
    before = len(app.PROMPTS)
    demo.say(f"\nuser:      {text}")
    demo.client.send("support_chat", "conv-1", "message", {"text": text})
    await demo.until(lambda: any(m["turn"] == turn for m in app.OUTBOX), f"the reply to turn {turn}", timeout=WAIT)
    reply = next(m for m in app.OUTBOX if m["turn"] == turn)
    cost = len(app.PROMPTS) - before
    demo.say(f"assistant: {reply['text']}")
    demo.say(f"           ({cost} model call{'s' if cost != 1 else ''} for this message; earlier turns are fixed)")
    return cost


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.OUTBOX.clear()
    app.ESCALATIONS.clear()
    app.PROMPTS.clear()
    async with running_demo(
        "agent_assistant", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        demo.client.start("support_chat", "conv-1", {"customer_id": "cust-1", "name": "Dana"})

        assert await say_and_wait(demo, "Where is my order o-1?", 0) == 2
        assert "T-100" in app.OUTBOX[-1]["text"]

        assert await say_and_wait(demo, "And what about o-9?", 1) == 2
        assert "can't find" in app.OUTBOX[-1]["text"] and "T-SECRET" not in str(app.PROMPTS)
        demo.say("           (o-9 is another customer's order. The model asked for it and was told 'no such row')")

        assert await say_and_wait(demo, "My order o-2 never came. Can someone help?", 2) == 3
        await demo.until(lambda: app.ESCALATIONS, "the hand-off", timeout=WAIT)
        assert app.ESCALATIONS == [
            {"conversation": "conv-1", "turn": 2, "reason": "o-2 is lost and the customer asked for help"}
        ]
        demo.say(f"           (handed to a person: {app.ESCALATIONS[0]['reason']!r})")

        assert await say_and_wait(demo, "How long do I have to return something?", 3) == 2
        carried = app.PROMPTS[-1]["messages"]
        assert [m["content"] for m in carried if m["role"] == "user" and isinstance(m["content"], str)] == [
            "Where is my order o-1?",
            "And what about o-9?",
            "My order o-2 never came. Can someone help?",
            "How long do I have to return something?",
        ]
        demo.say(f"           (the model was shown the whole conversation: {len(carried)} messages)")

        assert await say_and_wait(demo, "Thanks, bye", 4) == 1
        res = await demo.until(lambda: demo.client.result("support_chat", "conv-1"), "the conversation to finish")
        assert res.output == {"turns": 5}
        assert [m["turn"] for m in app.OUTBOX] == [0, 1, 2, 3, 4] and len(app.ESCALATIONS) == 1
        demo.say(f"\nfinished: 5 messages, {len(app.PROMPTS)} model calls, {len(app.OUTBOX)} replies sent once each")


if __name__ == "__main__":
    main(run)
