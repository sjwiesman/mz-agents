"""Ask Claude. Install mz-workflows[anthropic].

    from mz_workflows.agents.anthropic import Claude

    claude = app.model("claude", Claude("claude-opus-5-6"))

The worker finds credentials the way the Anthropic SDK does, from ANTHROPIC_API_KEY, an
`ant auth login` profile or workload identity. Pass client= to build the client yourself.
"""

from collections.abc import Callable
from typing import Literal

from mz_workflows.agents.model import Adapter, Reply, Request
from mz_workflows.agents.provider import ProviderTurn
from mz_workflows.sdk.policy import Measured, ObservationFailed

try:
    from anthropic import (
        APIStatusError,
        AsyncAnthropic,
        AsyncAnthropicBedrock,
        AsyncAnthropicVertex,
    )
except ImportError as exc:
    raise ImportError("Install mz-workflows[anthropic] to use Claude") from exc

type Effort = Literal["low", "medium", "high", "xhigh", "max"]
type Client = AsyncAnthropic | AsyncAnthropicBedrock | AsyncAnthropicVertex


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
        return self._begin().version

    def _begin(self) -> ProviderTurn:
        return ProviderTurn("anthropic", self.model, self.effort, self.max_tokens)

    def start(self) -> None:
        self._client = self._build()

    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        if self._client is None:
            self.start()
        assert self._client
        turn = self._begin()
        body = turn.body(request)
        try:
            # A long answer outlasts an idle connection, so stream it and wait for the end.
            async with self._client.messages.stream(**body) as stream:
                message = await stream.get_final_message()
        except APIStatusError as exc:
            # The SDK has already retried whatever could work. After any other error the engine asks again.
            if (reason := turn.refusal(exc.status_code)) is None:
                raise
            raise ObservationFailed(reason) from exc
        return turn.read(message, "content")
