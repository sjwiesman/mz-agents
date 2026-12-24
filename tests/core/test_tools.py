"""Script a tool of an agent against the core: what it can use, and what the run remembers."""

import pytest

from mz_workflows_contracts import application_pb2 as app, schema_pb2 as schema
from mz_workflows_contracts.application import Names
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_core.events import Answered, Blocked, Left, Refused, Unknown
from mz_workflows_core.invocation import Invocation
from mz_workflows_core.tools import Declined, Effect

STEP = app.Function(
    name="step",
    compute=app.Compute(),
    views=["a.rows"],
    outputs=["made"],
    calls=["acts", "child"],
    observes=["ask", "model"],
    maintain=["hold"],
    commit=["hold", "pay"],
)
NAMES = Names.of(
    app.Application(
        # Without a field the key is the whole target.
        actions=[app.Action(name=name, identity=schema.Identity()) for name in ("hold", "pay")]
        + [app.Action(name="book", identity=schema.Identity(fields=["id"]))],
        functions=[
            STEP,
            app.Function(name="child", compute=app.Compute()),
            app.Function(name="acts", compute=app.Compute(), commit=["pay"]),
            app.Function(name="books", compute=app.Compute(), maintain=["book"], commit=["book"]),
        ],
    )
)
LOST, NO, YES = pb.Answer(unknown="timed out"), pb.Answer(refusal="full"), pb.Answer(result="1")


def start(
    effects: dict[str, Effect] | None = None,
    fn: str = "step",
    *,
    views: list[str] | None = None,
    calls: list[str] | None = None,
    observes: list[str] | None = None,
    maintain: list[str] | None = None,
    commit: list[str] | None = None,
) -> tuple[Invocation, int]:
    core = Invocation(NAMES, fn, "[]")
    tool = app.Function(name="tool", views=views, calls=calls, observes=observes, maintain=maintain, commit=commit)
    core.enter_tool(core.root.call, tool, effects or {})
    return core, core.root.call


def ask(core: Invocation, call: int, action: str, kind: str, target: str, delay: int | None = None) -> int:
    """What a binding does for a declaration."""
    known = core.claim(call, action, kind, target, delay)
    return core.declare(call, action, kind, target, promote_after_ms=delay) if known is None else known


def answer(core: Invocation, *answers: pb.Answer):
    return core.receive(pb.Frame(values=pb.Values(answers=answers)))


@pytest.mark.parametrize(
    ("grants", "command", "message"),
    [
        ({}, lambda core, call: core.read(call, "a.rows", "k"), "undeclared view"),
        ({"views": ["a.rows"]}, lambda core, call: core.read(call, "@made", "k"), "undeclared view"),
        ({}, lambda core, call: core.call(call, "child", "[]"), "undeclared call"),
        ({"observes": ["ask"]}, lambda core, call: core.observe(call, "model", "[]"), "unauthorized observation"),
        ({"maintain": ["hold"]}, lambda core, call: ask(core, call, "hold", "commit", '"a"'), "unauthorized commit"),
        ({"commit": ["hold"]}, lambda core, call: ask(core, call, "hold", "maintain", '"a"'), "unauthorized maintain"),
        ({"maintain": ["hold"]}, lambda core, call: ask(core, call, "hold", "maintain", '"a"', 5), "commit authority"),
        ({"commit": ["hold"]}, lambda core, call: ask(core, call, "pay", "commit", '"a"'), "unauthorized commit"),
    ],
)
def test_a_tool_has_only_its_own_grants(grants, command, message):
    core, call = start(**grants)
    with pytest.raises(ProtocolError, match=message):
        command(core, call)
    assert core.batch.count == 0
    # The step itself has them.
    assert core.leave_tool(call) == Left({})
    command(core, call)


def test_an_earlier_answer_is_not_a_grant():
    core, call = start({"pay/a": Effect("commit", '"a"', result="1")})
    with pytest.raises(ProtocolError, match="unauthorized commit"):
        core.claim(call, "pay", "commit", '"a"')


@pytest.mark.parametrize(
    ("grants", "message"),
    [
        ({"views": ["a.other"]}, "cannot grant a.other"),
        ({"maintain": ["pay"]}, "cannot grant pay"),
        ({"calls": ["acts"]}, "must list the actions of acts"),
        ({"calls": ["acts"], "commit": ["hold"]}, "must list the actions of acts"),
    ],
)
def test_a_tool_cannot_get_more_than_its_step_has(grants, message):
    with pytest.raises(ProtocolError, match=message):
        start(**grants)


def test_one_tool_runs_at_a_time():
    core, call = start()
    with pytest.raises(ProtocolError, match="already running"):
        core.enter_tool(call, app.Function(), {})
    with pytest.raises(ProtocolError, match="still running"):
        core.complete(call, "1")
    core.leave_tool(call)
    with pytest.raises(ProtocolError, match="no tool is running"):
        core.leave_tool(call)
    core.complete(call, "1")


def test_an_equal_request_gets_the_first_handle():
    core, call = start(commit=["pay"])
    first = ask(core, call, "pay", "commit", '"a"')
    assert ask(core, call, "pay", "commit", '"a"') == first
    with pytest.raises(ProtocolError, match="already made"):
        core.declare(call, "pay", "commit", '"a"')
    assert core.batch.count == 1
    assert core.leave_tool(call) is None
    assert answer(core, YES) == Left({"pay/a": Effect("commit", '"a"', result="1")})


def test_a_later_tool_gets_the_first_answer():
    core, call = start({"pay/a": Effect("commit", '"a"', result="1")}, commit=["pay"])
    handle = ask(core, call, "pay", "commit", '"a"')
    assert core.wait(call, [handle], []) == Answered(("1",))
    assert core.batch.count == 0


@pytest.mark.parametrize("settled", [True, False])
@pytest.mark.parametrize(
    ("kind", "target", "delay"),
    [
        ("maintain", '{"id":"a","units":2}', 5),
        ("maintain", '{"id":"a","units":1}', 6),
        ("maintain", '{"id":"a","units":1}', None),
        ("commit", '{"id":"a","units":1}', None),
    ],
    ids=["target", "delay", "no delay", "kind"],
)
def test_a_used_key_keeps_its_terms(kind, target, delay, settled):
    terms = ("maintain", '{"id":"a","units":1}', 5)
    known = {"book/a": Effect(*terms, result="1")} if settled else {}
    core, call = start(known, fn="books", maintain=["book"], commit=["book"])
    ask(core, call, "book", *terms)
    count = core.batch.count
    with pytest.raises(Declined, match="book/a with other terms"):
        ask(core, call, "book", kind, target, delay)
    assert core.batch.count == count


def test_an_unknown_outcome_holds_back_other_commits_of_the_action():
    known = {"hold/a": Effect("maintain", '"a"', unknown="timed out")}
    core, call = start(known, maintain=["hold"], commit=["hold", "pay"])
    with pytest.raises(Declined, match="whether hold/a happened"):
        ask(core, call, "hold", "commit", '"b"')
    # The engine tries a refused hold again, and other actions have rules of their own.
    ask(core, call, "hold", "maintain", '"b"')
    ask(core, call, "pay", "commit", '"b"')
    assert core.batch.count == 2


def test_a_fresh_unknown_outcome_counts_at_once():
    core, call = start(commit=["pay"])
    handle = ask(core, call, "pay", "commit", '"a"')
    # Nobody has asked about the first one yet, so both can start together.
    ask(core, call, "pay", "commit", '"b"')
    core.wait(call, [handle], [])
    assert answer(core, LOST) == Unknown("timed out")
    with pytest.raises(Declined, match="whether pay/a happened"):
        ask(core, call, "pay", "commit", '"c"')


def test_leaving_waits_for_what_has_no_answer():
    core, call = start(maintain=["hold"], commit=["pay"])
    seen, _, _ = (
        ask(core, call, "pay", "commit", '"a"'),
        ask(core, call, "pay", "commit", '"b"'),
        ask(core, call, "hold", "maintain", '"c"', None),
    )
    core.wait(call, [seen], [])
    assert answer(core, NO) == Refused("full", observation=False)
    while core.take():
        pass
    assert core.leave_tool(call) is None
    batch = core.take()
    assert batch is not None and list(batch.facts[-1].fetch.effects) == [2, 3]
    left = answer(core, YES, LOST)
    assert left == Left(
        {
            "pay/a": Effect("commit", '"a"', refusal="full"),
            "pay/b": Effect("commit", '"b"', result="1"),
            "hold/c": Effect("maintain", '"c"', unknown="timed out"),
        },
        # The tool has looked at the refusal.
        unknown="timed out",
    )


def test_leaving_can_block():
    core, call = start(commit=["pay"])
    ask(core, call, "pay", "commit", '"a"')
    core.leave_tool(call)
    assert answer(core, pb.Answer()) == Blocked()
    core.suspend(call)


@pytest.mark.parametrize(
    ("answers", "event", "missed"),
    [
        ((NO, LOST), Refused("full", observation=False), "timed out"),
        ((LOST, LOST), Unknown("timed out"), None),
        ((LOST, NO), Unknown("timed out"), None),
        ((NO, NO), Refused("full", observation=False), None),
    ],
)
def test_a_refusal_does_not_hide_an_unknown_outcome(answers, event, missed):
    core, call = start(commit=["pay"])
    handles = [ask(core, call, "pay", "commit", target) for target in ('"a"', '"b"')]
    core.wait(call, handles, [])
    assert answer(core, *answers) == event
    left = core.leave_tool(call)
    assert isinstance(left, Left) and (left.unknown, left.refusal) == (missed, None)


def test_a_repeat_that_nobody_looks_at_still_tells_its_first_answer():
    known = {"pay/a": Effect("commit", '"a"', refusal="full")}
    core, call = start(known, commit=["pay"])
    ask(core, call, "pay", "commit", '"a"')
    assert core.leave_tool(call) == Left(known, refusal="full")
    # A tool that asks for nothing has missed nothing.
    core, call = start(known, commit=["pay"])
    assert core.leave_tool(call) == Left(known)
