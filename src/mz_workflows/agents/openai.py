"""Ask an OpenAI model through the Responses API. Install mz-workflows[openai].

    from mz_workflows.agents.openai import OpenAI

    model = app.model("model", OpenAI("gpt-5.2"))

The worker reads OPENAI_API_KEY as the OpenAI SDK does. Pass client= to build the client yourself.
"""

import json
from collections.abc import Callable
from typing import Any, Literal

from mz_workflows.agents.model import Adapter, Call, Reply, Request
from mz_workflows.sdk.policy import Measured, ObservationFailed

try:
    from openai import APIStatusError, AsyncOpenAI, omit
except ImportError as exc:
    raise ImportError("Install mz-workflows[openai] to use OpenAI") from exc

# Asking again could work. The SDK has already retried these by the time they reach us.
TRANSIENT = (408, 409, 429)


def text(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)


def parsed(answer: str) -> Any:
    """The JSON of an answer. Text that is not JSON fails its schema, and the model hears why."""
    try:
        return json.loads(answer)
    except json.JSONDecodeError:
        return answer


class OpenAI(Adapter):
    """An OpenAI model with its settings. Changing one asks every question again.

    Set effort for a reasoning model only. Others reject it.
    """

    def __init__(
        self,
        model: str,
        *,
        effort: Literal["none", "minimal", "low", "medium", "high", "xhigh"] | None = None,
        max_tokens: int = 16_000,
        client: Callable[[], AsyncOpenAI] = AsyncOpenAI,
    ):
        self.model, self.effort, self.max_tokens = model, effort, max_tokens
        self._build = client
        self._client: AsyncOpenAI | None = None

    @property
    def version(self) -> str:
        return f"openai-1/{self.model}/{self.effort}/{self.max_tokens}"

    def start(self) -> None:
        self._client = self._build()

    def input(self, request: Request) -> list[Any]:
        """The conversation so far. Past turns go back exactly as they came, including encrypted reasoning."""
        items: list[Any] = [{"role": "user", "content": request.prompt}]
        for past in request.history:
            assert isinstance(past.reply.raw, list)
            items.extend(past.reply.raw)
            items.extend(
                {
                    "type": "function_call_output",
                    "call_id": r.id,
                    "output": text({"error": r.content} if r.error else r.content),
                }
                for r in past.results
            )
            if past.note:
                items.append({"role": "user", "content": past.note})
        return items

    async def turn(self, request: Request) -> Measured[Reply]:
        if self._client is None:
            self.start()
        assert self._client
        tools: Any = [
            {
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters,
                "strict": False,
            }
            for tool in request.tools
        ]
        answer: Any = {"type": "json_schema", "name": "answer", "schema": request.output, "strict": False}
        try:
            # Nothing is stored with the provider. The request is the whole context.
            response = await self._client.responses.create(
                model=self.model,
                store=False,
                include=["reasoning.encrypted_content"] if self.effort else omit,
                max_output_tokens=self.max_tokens,
                instructions=request.instructions,
                input=self.input(request),
                tools=tools or omit,
                reasoning={"effort": self.effort} if self.effort else omit,
                text={"format": answer},
            )
        except APIStatusError as exc:
            if exc.status_code >= 500 or exc.status_code in TRANSIENT:
                raise
            raise ObservationFailed(f"OpenAI refused the request with status {exc.status_code}") from exc
        reply = self.read(response)
        return Measured(reply, response.usage.total_tokens if response.usage else self.bound(request))

    @staticmethod
    def read(response: Any) -> Reply:
        if response.status == "incomplete":
            reason = response.incomplete_details.reason if response.incomplete_details else "incomplete"
            return Reply(stopped="refused" if reason == "content_filter" else "truncated", detail=reason or "")
        if response.status != "completed":
            raise ObservationFailed(f"the response ended as {response.status}")
        parts = [part for item in response.output if item.type == "message" for part in item.content]
        if refusals := [part.refusal for part in parts if part.type == "refusal"]:
            return Reply(stopped="refused", detail=refusals[0])
        raw = [item.model_dump(mode="json", exclude_unset=True) for item in response.output]
        if calls := [item for item in response.output if item.type == "function_call"]:
            return Reply(calls=[Call(id=c.call_id, tool=c.name, arguments=parsed(c.arguments)) for c in calls], raw=raw)
        return Reply(output=parsed(response.output_text), raw=raw)
