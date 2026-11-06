"""A conversation with the assistant, showing what each message costs.

    python -m examples.assistant.demo [--keep]
"""

from __future__ import annotations

from typing import Any

from examples.assistant import app
from examples.harness import Demo, main, running_demo
from mz_agents.protocol import ModelCallRequest
from mz_agents.runtime.models import FakeModel, Model


def answer(req: ModelCallRequest) -> Any:
    """Searches for a question, answers from a search result, acknowledges anything else."""
    last = req.messages[-1]
    if last["role"] == "user":
        if "?" in last["content"]:
            return {"kind": "search", "query": last["content"]}
        return {"kind": "reply", "text": "Glad to help. Goodbye!" if "bye" in last["content"].lower() else "Noted."}
    if last["role"] == "tool":
        return {"kind": "reply", "text": f"From our help center: {last['content']}"}
    raise ValueError(f"unexpected transcript ending in {last['role']}")


async def say_and_wait(demo: Demo, fake: FakeModel, text: str, turn: int) -> int:
    before = len(fake.calls)
    demo.say(f"\nuser:      {text}")
    demo.client.send("assistant", "conv-1", "message", {"text": text})
    await demo.until(lambda: any(m["turn"] == turn for m in app.OUTBOX), f"the reply to turn {turn}")
    reply = next(m for m in app.OUTBOX if m["turn"] == turn)
    cost = len(fake.calls) - before
    demo.say(f"assistant: {reply['text']}")
    demo.say(f"           ({cost} model call{'s' if cost != 1 else ''} for this message; "
             f"earlier turns replayed from the ledger)")
    return cost


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.OUTBOX.clear()
    fake = FakeModel(answer)
    async with running_demo("assistant", app.ENDPOINT, "", [Model("default", "fake-1", fake)],
                            keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.client.start("assistant", "conv-1", {"user": "Dana"})
        assert await say_and_wait(demo, fake, "How long do I have to return a blender?", 0) == 2
        assert await say_and_wait(demo, fake, "Do you ship to Canada?", 1) == 2
        assert await say_and_wait(demo, fake, "Thanks, bye", 2) == 1
        res = await demo.until(lambda: demo.client.result("assistant", "conv-1"), "the conversation to finish")
        assert res.output == {"turns": 3}
        # Every reply was sent exactly once, though turn 0 was re-derived twice.
        assert [m["turn"] for m in app.OUTBOX] == [0, 1, 2]
        demo.say(f"\nfinished: 3 messages, {len(fake.calls)} model calls, {len(app.OUTBOX)} replies sent once each")


if __name__ == "__main__":
    main(run)
