"""A conversation with the assistant, showing what each message costs.

python -m examples.workflows.assistant.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.workflows.assistant import app


async def say_and_wait(demo: Demo, text: str, turn: int) -> int:
    before = len(app.PROMPTS)
    demo.say(f"\nuser:      {text}")
    demo.client.send("assistant", "conv-1", "message", {"text": text})
    await demo.until(lambda: any(m["turn"] == turn for m in app.OUTBOX), f"the reply to turn {turn}")
    reply = next(m for m in app.OUTBOX if m["turn"] == turn)
    cost = len(app.PROMPTS) - before
    demo.say(f"assistant: {reply['text']}")
    demo.say(f"           ({cost} model call{'s' if cost != 1 else ''} for this message; earlier turns are fixed)")
    return cost


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.OUTBOX.clear()
    app.PROMPTS.clear()
    async with running_demo("assistant", app.ENDPOINT, "", keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.client.start("assistant", "conv-1", {"user": "Dana"})
        assert await say_and_wait(demo, "How long do I have to return a blender?", 0) == 2
        assert await say_and_wait(demo, "Do you ship to Canada?", 1) == 2
        assert await say_and_wait(demo, "Thanks, bye", 2) == 1
        res = await demo.until(lambda: demo.client.result("assistant", "conv-1"), "the conversation to finish")
        assert res.output == {"turns": 3}
        # Every reply was sent exactly once.
        assert [m["turn"] for m in app.OUTBOX] == [0, 1, 2]
        demo.say(f"\nfinished: 3 messages, {len(app.PROMPTS)} model calls, {len(app.OUTBOX)} replies sent once each")


if __name__ == "__main__":
    main(run)
