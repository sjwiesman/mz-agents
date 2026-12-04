"""What a case last decided: the output and the effects of its newest done run."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from mz_workflows.sdk.declarations import Action


@dataclass(frozen=True)
class StandingEffect:
    """An effect the case's newest done run declared in the body, from `ctx.standing()`.

    action     the action's name.
    key        its business key, as text.
    args       its args: the action's args type when the endpoint serves the action, else JSON.
               Once the effect has a state these are the args it was sent with, which is what a
               later declaration with other `detail=` fields left unchanged.
    mode       "maintain" or "commit".
    state      the state it has reached, such as "confirmed", or None while it has not been sent.
    effect_id  its ID.
    """

    action: str
    key: str
    args: Any
    mode: Literal["maintain", "commit"]
    state: str | None
    effect_id: str
    _declared: Mapping[str, Any] = field(repr=False, compare=False, default_factory=dict)

    @property
    def happened(self) -> bool:
        """Whether the effect was sent and confirmed: there is something to take back."""
        return self.state == "confirmed"


@dataclass(frozen=True)
class Standing:
    """What `ctx.standing()` returns: the case's last decision. `output` is what its newest done
    run returned, as JSON, and `effects` what that run declared in the body. Both are empty for a
    case that has no done run yet."""

    output: Any = None
    effects: tuple[StandingEffect, ...] = ()

    def of(self, action: Action[Any, Any] | str) -> tuple[StandingEffect, ...]:
        """The standing effects of `action`."""
        name = action if isinstance(action, str) else action.name
        return tuple(e for e in self.effects if e.action == name)
