"""Hold a tool of an agent to its own grants, and make each request of a run once.

The step that runs a tool has the grants of every tool. While a tool runs, only its own count.

    core.enter_tool(1, Function(name="pay", commit=["refund"]), {})
    core.claim(1, "refund", "commit", target)       None, so this is a new request
    core.declare(1, "refund", "commit", target)     its handle
    core.leave_tool(1)                              None, so the runtime has to answer
    core.receive(frame)                             Left(effects={"refund/1": ...}, unknown="timed out")

The binding keeps the effects with the run and passes them to its next tool.
"""

from dataclasses import dataclass, field, replace

from mz_workflows_contracts import identify, loads
from mz_workflows_contracts.application import Names
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.schema_pb2 import Identity

GRANTS = ("views", "outputs", "calls", "observes", "maintain", "commit")


class Declined(Exception):
    """The run cannot ask for this. The model hears why, and the run goes on."""


@dataclass(frozen=True)
class Effect:
    """Something the run asked for, and what came of it. The first three fields are its terms."""

    kind: str
    target: str
    promote_after_ms: int | None = None
    result: str | None = None
    refusal: str | None = None
    unknown: str | None = None

    @property
    def terms(self) -> tuple[str, str, int | None]:
        return self.kind, self.target, self.promote_after_ms

    @property
    def answer(self) -> pb.Answer:
        return pb.Answer(result=self.result, refusal=self.refusal, unknown=self.unknown)

    def answered(self, answer: pb.Answer) -> "Effect":
        return replace(
            self,
            result=answer.result if answer.HasField("result") else None,
            refusal=answer.refusal if answer.HasField("refusal") else None,
            unknown=answer.unknown if answer.HasField("unknown") else None,
        )


def identity(action: str, by: Identity, payload: str) -> str:
    """The action and key of a target. An action name has no slash."""
    return f"{action}/{identify(by, loads(payload))}"


def check_tool(names: Names, step: Function, tool: Function):
    """A tool has no more than its step has, and it lists every action of what it calls."""
    for kind in GRANTS:
        if extra := set(getattr(tool, kind)) - set(getattr(step, kind)):
            raise ProtocolError(f"{step.name} cannot grant {min(extra)} to tool {tool.name}")
    for name in tool.calls:
        used = names.functions[name]
        if set(used.maintain) - set(tool.maintain) or set(used.commit) - set(tool.commit):
            raise ProtocolError(f"tool {tool.name} must list the actions of {name}")


@dataclass
class Scope:
    """A running tool: what it lists, what the run has asked for, and the handles this tool has for that.

    One run can ask for each key once, because the engine keeps one target for each. The same request
    again gets the first answer. Any other request for a used key is declined.

    While an outcome is unknown, the run cannot commit the same action under another key. A rule could
    refuse that for good, and a model tries it whatever its instructions say. Settling the outcome
    resumes the run from the first request, so the second can then go ahead.
    """

    grants: Function
    effects: dict[str, Effect]
    handles: dict[str, int] = field(default_factory=dict)

    def find(self, key: str, asked: Effect) -> Effect | None:
        """The equal request that the run has made before. None means that it can make this one."""
        if known := self.effects.get(key):
            if known.terms != asked.terms:
                raise Declined(f"This run already asked for {key} with other terms. It cannot change or repeat that.")
            return known
        if asked.kind == "commit":
            action = key.partition("/")[0]
            for other, effect in self.effects.items():
                if effect.unknown is not None and other.partition("/")[0] == action:
                    raise Declined(
                        f"Not attempted. Nobody knows yet whether {other} happened. Say that in your answer."
                    )
        return None
