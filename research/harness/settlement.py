"""A single in-memory owner issues and settles non-reversible commands in source order."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace

from .admission import Bid, Guard, Limits, Selector, Terms, admit, greedy, usage
from .planning import Proposal


@dataclass(frozen=True)
class Confirmed[R]:
    receipt: R


@dataclass(frozen=True)
class Refused:
    """A definitive refusal. An unanswered request never counts as a refusal."""

    reason: str


@dataclass(frozen=True)
class Attempt[T, R]:
    """One issued action, numbered within its ledger. Its outcome is None until settlement."""

    number: int
    bid: Bid[T]
    outcome: Confirmed[R] | Refused | None = None


@dataclass(frozen=True)
class Dispatch[T, R]:
    issued: tuple[Attempt[T, R], ...]
    blocked: tuple[tuple[Proposal[T], str], ...]


@dataclass(frozen=True)
class History[T, R]:
    """Read-only snapshot of a ledger's attempts at the time the planner reads it."""

    attempts: tuple[Attempt[T, R], ...]

    def current(self, key: str) -> Attempt[T, R] | None:
        """Find the pending or confirmed attempt for this operation, if any."""
        for attempt in reversed(self.attempts):
            if attempt.bid.proposal.key == key and not isinstance(attempt.outcome, Refused):
                return attempt
        return None

    def check(self, p: Proposal[T]) -> str | None:
        """Return a reason prior attempts block this proposal, or None if history permits it."""
        if active := self.current(p.key):
            return "pending receipt" if active.outcome is None else "already confirmed"
        if any(a.bid.proposal == p for a in self.attempts):
            return "previously refused"
        return None


class Ledger[T, R]:
    """In-memory record of issued actions with targets of type T and receipts of type R.

    Keep one ledger across updates for operations that share keys or capacity.
    A single writer issues attempts and settles replies. Pending and confirmed
    attempts both consume capacity. Planners read snapshots via history.
    """

    def __init__(self):
        self._history: dict[int, Attempt[T, R]] = {}

    @property
    def history(self) -> History[T, R]:
        return History(tuple(self._history.values()))

    def issue(
        self,
        proposals: Iterable[Proposal[T]],
        *,
        quote: Callable[[Proposal[T]], Terms],
        limits: Limits,
        guards: Iterable[Guard[T]] = (),
        select: Selector[T] = greedy,
    ) -> Dispatch[T, R]:
        """Run admission and record each accepted proposal as a numbered pending attempt.

        The caller sends the newly issued attempts to the provider.
        The caller supplies gross limits. A credit (such as an actual refund)
        increases a gross limit only when the application observes its receipt.
        """
        if any(type(n) is not int or n < 0 for n in limits.values()):
            raise ValueError("invalid limit")
        snapshot = self.history
        spent = usage(a.bid for a in snapshot.attempts if not isinstance(a.outcome, Refused))
        remaining = {k: max(0, n - spent[k]) for k, n in limits.items()}
        result = admit(proposals, quote=quote, limits=remaining, guards=(snapshot.check, *guards), select=select)
        issued = []
        for bid in result.accepted:
            number = len(self._history) + 1
            attempt = Attempt[T, R](number, bid)
            self._history[number] = attempt
            issued.append(attempt)
        return Dispatch(tuple(issued), result.blocked)

    def settle(self, number: int, outcome: Confirmed[R] | Refused) -> None:
        """Attach a definitive reply to its attempt number, even after the case disappears."""
        attempt = self._history[number]
        if not isinstance(outcome, (Confirmed, Refused)):
            raise TypeError("expected a definitive receipt")
        if attempt.outcome is not None and attempt.outcome != outcome:
            raise ValueError("conflicting receipt")
        self._history[number] = replace(attempt, outcome=outcome)
