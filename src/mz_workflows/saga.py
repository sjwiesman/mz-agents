"""Ordered compensation for a fixed plan under an immutable, durable driver."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel

from mz_workflows import Action, Ctx, EffectFailed


@dataclass(frozen=True)
class Stage[T, R]:
    forward: Action[T, R]
    target: T
    inverse: Action[R, Any]


class SagaResult(BaseModel):
    status: Literal["succeeded", "compensated", "blocked"]
    completed: int
    undone: int


async def run_saga(ctx: Ctx, steps: Sequence[Stage]) -> SagaResult:
    """Await each commit. Only a definitive refusal starts reverse compensation.

    Keep the plan and its driver stable through resolution. Each inverse takes
    the corresponding forward receipt, which must identify the obligation.
    On a blocked inverse the outstanding index is completed - undone - 1.
    """
    keys = set()

    def check(action, target):
        key = (action.name, action.key(target))
        if key in keys:
            raise ValueError("duplicate saga obligation")
        keys.add(key)

    for step in steps:
        if step.forward.kind != "commit" or step.inverse.kind != "commit":
            raise ValueError("a saga requires commit actions")
        check(step.forward, step.target)

    # Re-entry reconstructs the same prefix from durable receipts. A lost
    # answer suspends the caller before any earlier inverse can be admitted.
    stack = []
    for step in steps:
        try:
            receipt = await ctx.commit(step.forward, step.target)
        except EffectFailed:
            break
        stack.append((step.inverse, receipt))
    else:
        return SagaResult(status="succeeded", completed=len(stack), undone=0)

    for inverse, receipt in stack:
        check(inverse, receipt)
    for undone, (inverse, receipt) in enumerate(reversed(stack)):
        try:
            await ctx.commit(inverse, receipt)
        except EffectFailed:
            return SagaResult(status="blocked", completed=len(stack), undone=undone)
    return SagaResult(status="compensated", completed=len(stack), undone=len(stack))
