"""Let the core write a provider's request and read its response.

    turn = ProviderTurn("openai", "gpt-5.2", None, 16_000)
    body = turn.body(request)                      the JSON to send
    reply = turn.read(response, "output")          what the model answered, with its usage

An adapter owns the client, the transport and the errors of its SDK. The core owns everything that
workers in other languages must agree on: the version, the shape of a request, the meaning of a stop
reason or a status, and the usage.
"""

from typing import Any

from mz_workflows.agents.model import Reply, Request
from mz_workflows.sdk.policy import Measured, ObservationFailed
from mz_workflows_contracts import ContractError
from mz_workflows_host.planning import Plan, PlanError


class ProviderTurn:
    """One question to a provider. Turns can overlap, so each one needs its own."""

    def __init__(self, provider: str, model: str, effort: str | None, max_tokens: int):
        self._plan = Plan("model", provider=provider, model=model, effort=effort, max_tokens=max_tokens)
        self.version: str = self._plan.next["ready"]["version"]

    def body(self, request: Request) -> dict[str, Any]:
        """The arguments for the provider's SDK. A setting that does not apply is absent."""
        return self._plan.send("request", request=request.model_dump(mode="json"))["send"]["body"]

    def read(self, response: Any, content: str) -> Reply | Measured[Reply]:
        """Read a response of the provider's SDK. content names the field with what the model wrote.

        The usage is absent if the provider did not count it. Raises ObservationFailed if the response
        has no answer to give.
        """
        # The SDK can know fewer stop reasons than the provider sends, which is no reason to warn.
        body = response.model_dump(mode="json", exclude_unset=True, exclude={content}, warnings=False)
        written = [item.model_dump(mode="json", exclude_unset=True) for item in getattr(response, content) or []]
        problem = None
        try:
            found = self._plan.send("response", body={**body, content: written})
        except (ContractError, PlanError) as exc:
            # The model can write a value that has no canonical JSON, such as an integer that is too long.
            # The rest of the response still has the stop reason and the usage. If the core refuses that
            # too, the model is not at fault and the error stands.
            problem = str(exc)
            found = self._plan.send("response", body={**body, content: []})
        if "failure" in found:
            raise ObservationFailed(found["failure"]["message"])
        reply = Reply.model_validate(found["reply"]["reply"])
        if problem is not None and reply.stopped is None:
            reply = Reply(stopped="schema", detail=problem)
        usage = found["reply"]["usage"]
        return reply if usage is None else Measured(reply, usage)

    def refusal(self, status: int) -> str | None:
        """Why asking again cannot help after this HTTP status, or None if it can."""
        found = self._plan.send("status", code=status)
        return None if "retry" in found else found["failure"]["message"]
