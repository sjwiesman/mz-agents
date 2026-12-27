"""Ask an OpenAI model through the Responses API. Install mz-workflows[openai].

    from mz_workflows.agents.openai import OpenAI

    model = app.model("model", OpenAI("gpt-5.2"))

The worker reads OPENAI_API_KEY as the OpenAI SDK does. Pass client= to build the client yourself.
"""

from collections.abc import Callable
from typing import Literal

from mz_workflows.agents.model import Adapter, Reply, Request
from mz_workflows.agents.provider import ProviderTurn
from mz_workflows.sdk.policy import Measured, ObservationFailed

try:
    from openai import APIStatusError, AsyncOpenAI
except ImportError as exc:
    raise ImportError("Install mz-workflows[openai] to use OpenAI") from exc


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
        return self._begin().version

    def _begin(self) -> ProviderTurn:
        return ProviderTurn("openai", self.model, self.effort, self.max_tokens)

    def start(self) -> None:
        self._client = self._build()

    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        if self._client is None:
            self.start()
        assert self._client
        turn = self._begin()
        body = turn.body(request)
        try:
            response = await self._client.responses.create(**body)
        except APIStatusError as exc:
            # The SDK has already retried whatever could work. After any other error the engine asks again.
            if (reason := turn.refusal(exc.status_code)) is None:
                raise
            raise ObservationFailed(reason) from exc
        return turn.read(response, "output")
