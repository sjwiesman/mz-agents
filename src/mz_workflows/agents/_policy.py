"""An access list, read as a view, deciding what a model may read and ask for."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from mz_workflows.sdk._fold import Continue, ReplayCtx, Stop
from mz_workflows.sdk.declarations import Action, View
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.history import History, space

if TYPE_CHECKING:
    from mz_workflows.sdk.ctx import Ctx

WITHDRAWN = "[withdrawn: this is no longer available to you]"
WITHDRAWN_ANSWER = "[an earlier answer was withdrawn: what it was based on is no longer available]"


@dataclass(frozen=True)
class Permit:
    """One grant of a policy: the row of the access list that must exist. From `Policy.permit`."""

    view: View[Any]
    key: str

    def granted(self, ctx: Ctx | ReplayCtx) -> bool:
        """Whether the grant holds now. It is a read: the body runs again when the grant appears
        or goes, and so does a gate check that asked."""
        if not self.key:
            return False  # A part held the separator: it could have named another grant's parts.
        return self.key in ctx.rows(self.view, fields=self.view.columns[:1])

    def tag(self) -> dict[str, str]:
        return {"view": self.view.relation, "key": self.key}


class Policy:
    """A security policy as a view: a row of `grants` is one thing someone may do.

        grants = view("hr.worker_authorization", key="grant_id", row=Grant)
        can = Policy(grants)                      # grant_id is user|domain|permission|worker

        Read(pay, fields=("salary",), permit=lambda worker: can.permit(user, "Compensation", "View", worker))
        Commit(set_salary, bind={"by": user},
               check=can.check(lambda a: can.permit(user, "Compensation", "Modify", a.worker)))
        can.guard(set_salary, lambda a: can.permit(a.by, "Compensation", "Modify", a.worker))

    The policy itself is SQL, and may be as involved as SQL allows: a recursive org hierarchy,
    roles, groups. The view lists its conclusions, one row per grant, keyed by the grant's parts
    joined with `sep`. Nothing here evaluates a policy. It reads whether a row is there.

    Because a grant is read, it is a dependency like any other row:

    - a `Read` whose permit does not hold tells the model the same as for a row that is absent,
      and the row itself is not read;
    - a body that read under a grant runs again when the grant goes;
    - in a conversation, what earlier turns read under a grant that has since gone is withdrawn
      from what the model is shown (`run_agent` does this for the messages it is given);
    - `guard` holds an effect at the gate unless its grant holds when it would be sent.
    """

    def __init__(self, grants: View[Any], *, sep: str = "|") -> None:
        if not isinstance(grants, View):
            raise UsageError(f"Policy takes a view, one row per grant, not {grants!r}")
        self.grants, self.sep = grants, sep

    def __describe__(self) -> dict[str, Any]:
        """What the policy is, for an agent's seed: its view and separator."""
        return {"grants": self.grants.relation, "sep": self.sep}

    def permit(self, *parts: Any) -> Permit:
        """The grant these parts name: the row whose key is the parts joined with `sep`. A part that
        holds `sep` names no grant: a model that supplies one part must not be able to write another."""
        texts = [str(p) for p in parts]
        if any(self.sep in t or not t for t in texts):
            return Permit(self.grants, "")
        return Permit(self.grants, self.sep.join(texts))

    def check(self, permit: Callable[[Any], Permit]) -> Callable[[Ctx, Any], str | None]:
        """A `check=` for a `Maintain` or `Commit` entry: refuses the model's request unless
        `permit(args)` holds when the model asks. The model is told it is not permitted."""

        def not_permitted(ctx: Ctx, args: Any) -> str | None:
            return None if permit(args).granted(ctx) else "You are not permitted to do that."

        return not_permitted

    def guard(self, action: Action[Any, Any], permit: Callable[[Any], Permit]) -> None:
        """Holds every effect of `action` at the gate unless `permit(args)` holds when it would be
        sent, whoever declared it. It is the action's `hold_while` check: it fails closed, and it is
        asked again when the policy changes, so an effect whose grant was revoked while it waited is
        not sent, and one whose grant arrives is."""

        def not_permitted(ctx: Ctx, args: Any) -> bool:
            return not permit(args).granted(ctx)

        action.hold_while(not_permitted)


@dataclass
class Guarded:
    """What a guarded read tells the model, with the grant it was read under."""

    content: Any
    permit: Permit


def withdraw(ctx: Ctx | ReplayCtx, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`messages` as a model may be shown them now. A tool result read under a grant that no longer
    holds is withdrawn, and so is everything the model wrote or a tool told it after that message,
    across later messages from a person too, since any of it may repeat what was withdrawn:

    - the model's text becomes WITHDRAWN_ANSWER, and its thinking blocks are dropped;
    - a `tool_use` block keeps its `id` and `name`, and its input becomes `{"withdrawn": true}`;
    - a `tool_result` block keeps its `tool_use_id`, and its content becomes WITHDRAWN, whether or
      not it was read under a grant: a function entry may return what it was called with.

    A person's own messages stay. So every `tool_use` keeps its `tool_result`. What was already sent
    or said before the grant went is not taken back. Each grant checked is a read of the run."""
    views = {v.relation: v for v in ctx.views}
    out: list[dict[str, Any]] = []
    tainted = False  # A message before this one held a withdrawn result.
    for m in messages:
        content = m.get("content")
        if m.get("role") == "user" and isinstance(content, list):
            blocks = []
            withdrawn = False
            for block in content:
                b: Any = block
                if isinstance(b, dict) and b.get("type") == "tool_result" and tainted:
                    b = {**b, "content": WITHDRAWN, "withdrawn": True}
                tag: Any = b.get("permit") if isinstance(b, dict) else None
                if tag is not None and not b.get("withdrawn"):
                    view = views.get(tag["view"])
                    if view is None or not Permit(view, tag["key"]).granted(ctx):  # Unknown policy: closed.
                        b = {**b, "content": WITHDRAWN, "withdrawn": True}
                withdrawn = withdrawn or bool(isinstance(b, dict) and b.get("withdrawn"))
                blocks.append(b)
            m = {**m, "content": blocks}
            tainted = tainted or withdrawn
        elif m.get("role") == "assistant" and tainted:
            if isinstance(content, str):
                m = {**m, "content": WITHDRAWN_ANSWER}
            else:
                m = {**m, "content": [w for b in content or [] if (w := _withdrawn_block(b)) is not None]}
        out.append(m)
    return out


async def withdrawn(ctx: Ctx | ReplayCtx, history: History, *, name: str) -> History:
    """`history` as `withdraw` would leave it. Each grant a message was read under is checked once,
    whatever number of messages name it, and the history is copied only when a grant has gone.

    The grants each tree of the history names are gathered by a `ctx.fold` named after `name` and the
    tree's ID, so a run reuses what an earlier run gathered for every tree the history still holds: as
    a conversation grows, each message is read again only when the tree that holds it is merged into a
    larger one, a logarithmic number of times in all."""
    tags: dict[str, dict[str, str]] = {}
    space().store(history)  # A history built in this run: its trees are loaded by ID below.
    for oid, size in history.trees():
        found = await ctx.fold(f"{name}:grants:{oid}", init=[], inputs=[oid, size], step=_tree_grants)
        for tag in found:
            tags.setdefault(f"{tag['view']}|{tag['key']}", tag)
    views = {v.relation: v for v in ctx.views}
    for tag in tags.values():
        view = views.get(tag["view"])
        if view is None or not Permit(view, tag["key"]).granted(ctx):  # Unknown policy: closed.
            return History(withdraw(ctx, history.materialize()))
    return history


async def _tree_grants(r: ReplayCtx, i: int, state: list[Any], tree: list[Any]) -> Continue[Any] | Stop[Any]:
    """The grants the messages of one tree of a history were read under, in order of first use."""
    out: list[Any] = []
    for m in History.tree(tree[0], tree[1], space().load):
        content = m.get("content") if isinstance(m, dict) else None
        if isinstance(content, list):
            for b in content:
                tag = b.get("permit") if isinstance(b, dict) and not b.get("withdrawn") else None
                if isinstance(tag, dict) and tag not in out:
                    out.append(tag)
    return Stop(out)


def _withdrawn_block(b: Any) -> Any:
    """A block the model wrote after a withdrawn result, as it may be shown: None to drop it."""
    if not isinstance(b, dict):
        return b
    kind = b.get("type")
    if kind == "text":
        return {**b, "text": WITHDRAWN_ANSWER}
    if kind == "tool_use":
        return {**b, "input": {"withdrawn": True}}
    if kind in ("thinking", "redacted_thinking"):
        return None
    return b
