"""Ask Claude. Install mz-workflows[anthropic].

    from mz_workflows.agents.anthropic import Claude

    claude = app.model("claude", Claude("claude-opus-5-6"))

The worker finds credentials the way the Anthropic SDK does, from ANTHROPIC_API_KEY, an
`ant auth login` profile or workload identity. Pass client= to build the client yourself.
"""

import json
from collections.abc import Callable
from typing import Any, Literal

from mz_workflows.agents.model import Adapter, Call, Reply, Request
from mz_workflows.sdk.policy import Measured, ObservationFailed

try:
    from anthropic import (
        APIStatusError,
        AsyncAnthropic,
        AsyncAnthropicBedrock,
        AsyncAnthropicVertex,
        omit,
        transform_schema,
    )
except ImportError as exc:
    raise ImportError("Install mz-workflows[anthropic] to use Claude") from exc

type Effort = Literal["low", "medium", "high", "xhigh", "max"]
type Client = AsyncAnthropic | AsyncAnthropicBedrock | AsyncAnthropicVertex

# Asking again could work. The SDK has already retried these by the time they reach us.
TRANSIENT = (408, 409, 429)


def text(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)


class Claude(Adapter):
    """A Claude model with adaptive thinking. Changing a setting asks every question again."""

    def __init__(
        self,
        model: str,
        *,
        effort: Effort = "medium",
        max_tokens: int = 16_000,
        client: Callable[[], Client] = AsyncAnthropic,
    ):
        self.model, self.effort, self.max_tokens = model, effort, max_tokens
        self._build = client
        self._client: Client | None = None

    @property
    def version(self) -> str:
        return f"anthropic-1/{self.model}/{self.effort}/{self.max_tokens}"

    def start(self) -> None:
        self._client = self._build()

    def messages(self, request: Request) -> list[Any]:
        """The conversation so far. Past turns go back exactly as they came.

        Claude signs its thinking for the messages before it, so the conversation only grows.
        """
        messages: list[Any] = [{"role": "user", "content": request.prompt}]
        for past in request.history:
            messages.append({"role": "assistant", "content": past.reply.raw})
            results = [
                {"type": "tool_result", "tool_use_id": r.id, "content": text(r.content), "is_error": r.error}
                for r in past.results
            ]
            messages.append({"role": "user", "content": results or past.note})
        return messages

    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        if self._client is None:
            self.start()
        assert self._client
        config: Any = {
            "effort": self.effort,
            "format": {"type": "json_schema", "schema": transform_schema(request.output)},
        }
        tools: Any = [
            {"name": tool.name, "description": tool.description, "input_schema": tool.parameters}
            for tool in request.tools
        ]
        try:
            # A long answer outlasts an idle connection, so stream it and wait for the end.
            async with self._client.messages.stream(
                model=self.model,
                max_tokens=self.max_tokens,
                system=request.instructions,
                messages=self.messages(request),
                tools=tools or omit,
                thinking={"type": "adaptive"},
                output_config=config,
                cache_control={"type": "ephemeral"},
            ) as stream:
                message = await stream.get_final_message()
        except APIStatusError as exc:
            if exc.status_code >= 500 or exc.status_code in TRANSIENT:
                raise
            raise ObservationFailed(f"Anthropic refused the request with status {exc.status_code}") from exc
        reply = self.read(message)
        if message.stop_reason is None:
            # The final usage arrives with the stop reason. Until then the output count is provisional.
            return reply
        usage = message.usage
        used = (
            usage.input_tokens
            + (usage.cache_creation_input_tokens or 0)
            + (usage.cache_read_input_tokens or 0)
            + usage.output_tokens
        )
        return Measured(reply, used)

    @staticmethod
    def read(message: Any) -> Reply:
        """Check why the message ended before using any of it. A cut-off tool call can look complete."""
        reason = str(message.stop_reason)
        stops: dict[str, Any] = {
            "refusal": "refused",
            "max_tokens": "truncated",
            "model_context_window_exceeded": "truncated",
            "schema_enforcement_failed": "schema",
        }
        if reason in stops:
            return Reply(stopped=stops[reason], detail=reason)
        raw = [block.model_dump(mode="json", exclude_unset=True) for block in message.content]
        found = [block for block in message.content if block.type == "tool_use"]
        if reason == "tool_use" and found:
            return Reply(calls=[Call(id=b.id, tool=b.name, arguments=b.input) for b in found], raw=raw)
        texts = [block.text for block in message.content if block.type == "text"]
        return Reply(output=parsed(texts[-1] if texts else ""), raw=raw)


def parsed(answer: str) -> Any:
    """The JSON of an answer. Text that is not JSON fails the output schema, and the model hears why."""
    try:
        return json.loads(answer)
    except json.JSONDecodeError:
        return answer
