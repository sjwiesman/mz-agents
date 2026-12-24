"""Run a decision and its policy, and describe what the decision proposes.

The core checks a proposal against the declaration, and the runtime applies the rules. This module has
the user's code and its types.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel, TypeAdapter

from .actions import Policy, require_plain, serialize_rules
from .codec import encode, to_epoch_ms
from .declarations import Decision, View, milliseconds

if TYPE_CHECKING:
    from .worker import ReadContext

# None can be a result, so it cannot stand for a missing one.
_UNSET: Any = object()


@dataclass(frozen=True)
class Review[O]:
    """Wait for a row that approves or rejects a proposal.

        Review(VOTES, accept="approved", release={"rejected": "no", "expired": "no answer"},
               timeout=timedelta(hours=1))

    Args:
        view: Where the answers appear. The decision reads it, and it has a text field named outcome.
        accept: The outcome that publishes the proposed value.
        release: The other outcomes, each with the result to publish. They give back what the rules took.
        timeout: Publish the result for "expired", which release then needs, after this long.
    """

    view: View[Any]
    accept: str
    release: Mapping[str, O]
    timeout: timedelta | None = None


@dataclass(frozen=True)
class Proposal[O]:
    """What a decision returns if it has rules or needs approval.

        return Proposal("paid", otherwise="late", deadline=payment.pay_by)

    Args:
        value: The result if the rules pass and the reviewer accepts.
        otherwise: The result if a rule refuses. Give one exactly if the decision has rules.
        deadline: Publish otherwise if the rules still wait at this time, which needs a timezone.
        review: Wait for an approval. The rules hold what they took meanwhile.
    """

    value: O
    otherwise: O = _UNSET
    deadline: datetime | None = None
    review: Review[O] | None = None


type Decider[I, O] = Callable[["ReadContext", I], O | Proposal[O]]


class BoundDecision[I: BaseModel, O]:
    """A decision with the code that this worker has for it."""

    def __init__(self, decision: Decision[I, O], body: Decider[I, O], policy: Policy[I] | None):
        if (policy is None) != (not decision.limited_by):
            raise ValueError(f"decision {decision.name}: bind rules exactly if it declares limited_by")
        require_plain(body)
        self.decision, self.body, self.policy = decision, body, policy
        self.row: TypeAdapter[I] = TypeAdapter(decision.over.row)
        self.result: TypeAdapter[O] = TypeAdapter(decision.output)

    def run(self, ctx: "ReadContext", token: int, raw: str) -> pb.Decide:
        """Call the function with a row, and describe its proposal."""
        returned = self.body(ctx, self.row.validate_json(raw, strict=True))
        proposal = returned if isinstance(returned, Proposal) else Proposal(returned)
        decide = pb.Decide(token=token, result=encode(self.result, proposal.value))
        if proposal.otherwise is not _UNSET:
            decide.otherwise = encode(self.result, proposal.otherwise)
        if proposal.deadline is not None:
            decide.deadline_ms = to_epoch_ms(proposal.deadline)
        if proposal.review is not None:
            decide.pending.CopyFrom(self._review(proposal.review))
        return decide

    def rules(self, payload: str) -> bytes:
        """Evaluate the policy on a row of its own, and return serialized Rules."""
        if self.policy is None:
            raise LookupError(f"decision {self.decision.name} has no policy")
        takes = self.policy(self.row.validate_json(payload, strict=True))
        return serialize_rules(f"decision {self.decision.name}", takes, self.decision.limited_by)

    def _review(self, review: Review[Any]) -> pb.Review:
        where = f"decision {self.decision.name}: review timeout"
        return pb.Review(
            source=review.view.name,
            accept=review.accept,
            release={label: encode(self.result, value) for label, value in review.release.items()},
            timeout_ms=None if review.timeout is None else milliseconds(where, review.timeout),
        )
