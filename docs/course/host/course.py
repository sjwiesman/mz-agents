"""What a lesson's program can import from the course."""

import asyncio
from hashlib import sha256

from mz_workflows.agents import Adapter, Reply, Request


class Questions:
    """What the model has been asked, and what the reader said."""

    def __init__(self, replies: dict[str, dict]):
        self.replies = replies
        self.open: dict | None = None
        self.answer: asyncio.Future | None = None
        self.asked = asyncio.Event()

    async def ask(self, request: Request) -> dict:
        """The reader's reply. Without one the run stops here until the page brings it."""
        key = sha256(request.model_dump_json(include={"agent", "prompt", "history"}).encode()).hexdigest()[:16]
        if key not in self.replies:
            self.open = {"key": key, "request": request.model_dump(mode="json")}
            self.answer = asyncio.get_running_loop().create_future()
            self.asked.set()
            self.replies[key] = await self.answer
        return self.replies[key]

    def resume(self, reply: dict):
        assert self.answer
        self.open = None
        self.asked.clear()
        self.answer.set_result(reply)


class You(Adapter):
    """A model that you play. Each question waits on the page until you choose a tool or an answer."""

    version = "you"
    questions: Questions

    async def turn(self, request: Request) -> Reply:
        return Reply.model_validate(await self.questions.ask(request))
