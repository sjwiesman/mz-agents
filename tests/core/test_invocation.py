"""Script the core as a binding would, with a specification and protocol messages alone."""

import gc
import subprocess
import sys
import weakref

import pytest

from mz_workflows_contracts import application_pb2 as app, schema_pb2 as schema
from mz_workflows_contracts.application import Names
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_core.events import (
    Answered,
    Blocked,
    Enter,
    Finished,
    Refused,
    Returned,
    Row,
    Unknown,
)
from mz_workflows_core.invocation import Invocation
from mz_workflows_core.state import MEMO

TEXT = schema.Type(text=schema.Text())
NUMBER = schema.Type(integer=schema.Integer())


def view(name: str, of: schema.Type) -> app.View:
    record = schema.Record(fields=[schema.Field(name="outcome", type=of)])
    return app.View(name=name, row=schema.Schema(root=schema.Type(record=record)))


NAMES = Names.of(
    app.Application(
        views=[view("a.rows", NUMBER), view("a.votes", TEXT)],
        functions=[
            app.Function(
                name="root",
                workflow=app.Workflow(over="a.rows"),
                views=["a.rows"],
                outputs=["made"],
                calls=["acts", "child"],
                observes=["ask"],
                maintain=["hold"],
                commit=["hold", "pay"],
            ),
            app.Function(name="child", compute=app.Compute(), calls=["child"], views=["a.rows"]),
            app.Function(name="acts", compute=app.Compute(), commit=["pay"]),
            app.Function(name="made", decision=app.Decision(over="a.rows"), views=["a.rows", "a.votes"]),
            app.Function(name="ruled", decision=app.Decision(over="a.rows", rules=app.RuleSettings())),
            app.Function(name="paged", decision=app.Decision(over="a.rows", page=app.Page()), views=["a.votes"]),
        ],
    )
)


def start(fn: str = "root", args: str = "{}", **options) -> tuple[Invocation, int]:
    core = Invocation(NAMES, fn, args, **options)
    assert core.root == Enter(core.root.call, fn, args)
    return core, core.root.call


def sent(core: Invocation) -> list[pb.Fact]:
    facts = []
    while batch := core.take():
        facts.extend(batch.facts)
    return facts


def values(**fields) -> pb.Frame:
    return pb.Frame(values=pb.Values(**fields))


def found(position: int = 0, **fields) -> pb.Frame:
    reference = pb.Reference(position=position, occurrence=str(position))
    return pb.Frame(found=pb.Found(reference=reference, **fields))


def answers(*receipts: pb.Answer, observations=()) -> pb.Frame:
    return values(answers=receipts, observations=observations)


def test_imports_nothing_from_an_sdk():
    code = (
        "import sys, mz_workflows_core.invocation\n"
        "names = {name.partition('.')[0] for name in sys.modules}\n"
        "print(sorted(names & {'mz_workflows', 'mz_workflows_runtime', 'pydantic', 'greenlet', 'websockets'}))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_a_read_is_asked_once():
    core, root = start()
    assert core.read(root, "a.rows", "k") is None
    assert sent(core) == [pb.Fact(fetch=pb.Fetch(fn="root", source="a.rows", key="k"))]
    assert core.receive(values(read_id=1, payload="null")) == Row("null")
    assert core.read(root, "a.rows", "k") == Row("null")
    assert core.read(root, "@made", "k") is None
    assert core.receive(values(read_id=3)) == Row(None)
    assert core.complete(root, "1") == Finished(4)
    reread, fetch, end = sent(core)
    assert (reread.reread, fetch.fetch.source, end.end.result) == (1, "@made", "1")


def stop_at_a_row(core: Invocation, root: int):
    core.read(root, "a.rows", "k")
    assert core.receive(values(read_id=1, blocked=True)) == Blocked()


def stop_at_a_gap(core: Invocation, root: int):
    core.budget = 0
    core.call(root, "child", "[1]")
    assert core.receive(found()) == Blocked()


def stop_at_a_child(core: Invocation, root: int):
    core.call(root, "child", "[1]")
    child = core.receive(found())
    assert isinstance(child, Enter)
    stop_at_a_row(core, child.call)
    assert core.suspend(child.call) == Blocked()


def stop_at_a_freeze(core: Invocation, root: int):
    core.call(root, "child", "[1]", freeze=True)
    assert core.receive(found(result="4")) == Blocked()


def stop_at_a_group(core: Invocation, root: int):
    core.wait(root, [core.observe(root, "ask", "[1]")], [None])
    assert core.receive(answers(observations=[pb.Answer()])) == Blocked()


def stop_at_a_timer(core: Invocation, root: int):
    assert core.sleep(root, 42)


def stop_at_a_doubt(core: Invocation, root: int):
    core.wait(root, [core.recall(root, pb.Answer(unknown="timed out"))], [])
    assert core.pause(root)


@pytest.mark.parametrize(
    ("stop", "end"),
    [
        (stop_at_a_row, pb.End(suspended=True)),
        (stop_at_a_gap, pb.End(suspended=True)),
        (stop_at_a_child, pb.End(suspended=True)),
        (stop_at_a_freeze, pb.End(step=True)),
        (stop_at_a_group, pb.End(suspended=True)),
        (stop_at_a_timer, pb.End(deadline_ms=42)),
        (stop_at_a_doubt, pb.End(paused=True)),
    ],
)
def test_a_call_that_has_to_stop_can_only_be_suspended(stop, end):
    core, root = start()
    assert not core.stopped(root)
    stop(core, root)
    assert core.stopped(root)
    count = core.batch.count
    for command in (
        lambda: core.read(root, "a.rows", "k"),
        lambda: core.read(root, "a.rows", "other"),
        lambda: core.call(root, "child", "[2]"),
        lambda: core.clock(root),
        lambda: core.sleep(root, 50),
        lambda: core.authorize(root, "pay", "commit"),
        lambda: core.declare(root, "pay", "commit", "1"),
        lambda: core.compensate(root, 1),
        lambda: core.observe(root, "ask", "[1]"),
        lambda: core.recall(root, pb.Answer(result="1")),
        lambda: core.questions(root, []),
        lambda: core.wait(root, [], []),
        lambda: core.pause(root),
        lambda: core.complete(root, "1"),
        lambda: core.decide(root, pb.Final(result="1")),
    ):
        with pytest.raises(ProtocolError, match="has to stop"):
            command()
    assert core.batch.count == count
    assert core.suspend(root) == Finished(count + 1)
    assert sent(core)[-1] == pb.Fact(end=end)
    assert not core.stopped(root)


def test_only_recent_reads_are_remembered():
    core, root = start()
    for i in range(MEMO + 1):
        assert core.read(root, "a.rows", str(i)) is None
        core.receive(values(read_id=i + 1))
    assert core.read(root, "a.rows", "1") == Row(None)
    assert core.read(root, "a.rows", "0") is None


def test_a_miss_runs_the_child_and_a_repeat_cites_it():
    core, root = start()
    assert core.call(root, "child", "[1]") is None
    child = core.receive(found())
    assert isinstance(child, Enter) and (child.fn, child.args) == ("child", "[1]")
    with pytest.raises(ProtocolError, match="not running"):
        core.read(root, "a.rows", "k")
    assert core.complete(child.call, "4") == Returned("4")
    with pytest.raises(ProtocolError, match="not running"):
        core.read(child.call, "a.rows", "k")
    assert core.call(root, "child", "[1]") == Returned("4")
    assert core.complete(root, "8") == Finished(4)
    assert [fact.WhichOneof("site") for fact in sent(core)] == ["lookup", "end", "repeat", "end"]


def test_a_hit_runs_nothing():
    core, root = start(budget=0)
    core.call(root, "child", "[1]")
    assert core.receive(found(result="4")) == Returned("4")
    assert core.call(root, "child", "[1]") == Returned("4")


def test_a_suspended_child_suspends_its_caller():
    core, root = start()
    core.call(root, "child", "[1]")
    child = core.receive(found())
    assert isinstance(child, Enter)
    assert core.suspend(child.call) == Blocked()
    assert core.suspend(root) == Finished(3)
    assert [fact.end.suspended for fact in sent(core)[1:]] == [True, True]


def test_the_budget_ends_in_a_gap():
    core, root = start(budget=1)
    core.call(root, "child", "[1]")
    child = core.receive(found())
    assert isinstance(child, Enter)
    core.call(child.call, "child", "[2]")
    assert core.receive(found()) == Blocked()
    # The gap ends the call that did not run, so the child is still on top.
    assert core.suspend(child.call) == Blocked()
    assert core.suspend(root) == Finished(5)
    assert [fact.end.WhichOneof("outcome") for fact in sent(core)[2:]] == ["gap", "suspended", "suspended"]


@pytest.mark.parametrize("hit", [True, False])
def test_a_frozen_answer_counts_once_it_is_sealed(hit):
    core, root = start()
    core.call(root, "child", "[1]", freeze=True)
    [lookup] = sent(core)
    assert lookup.lookup.step
    event = core.receive(found(result="4") if hit else found())
    if isinstance(event, Enter):
        event = core.complete(event.call, "4")
    assert event == Blocked()
    core.suspend(root)
    assert sent(core)[-1].end.step

    core, root = start()
    core.call(root, "child", "[1]", freeze=True)
    assert core.receive(pb.Frame(found=pb.Found(result="4", sealed=True))) == Returned("4")
    # A live call of the same question is another request.
    assert core.call(root, "child", "[1]") is None


def test_a_group_asks_for_each_answer_once():
    core, root = start()
    hold = core.declare(root, "hold", "maintain", '"a"', promote_after_ms=5, rules=Rules())
    first, second = core.observe(root, "ask", "[1]"), core.observe(root, "ask", "[1]")
    group = [first, hold, second, hold]
    assert core.questions(root, group) == (("ask", "[1]"),)
    assert core.wait(root, group, [Rules()]) is None
    declare, fetch = sent(core)
    assert declare.declare.promote_after_ms == 5 and declare.declare.HasField("rules")
    assert list(fetch.fetch.effects) == [1]
    assert fetch.fetch.observations == [pb.Query(name="ask", args="[1]", rules=Rules())]
    event = core.receive(answers(pb.Answer(result='"r"'), observations=[pb.Answer(result="7")]))
    assert event == Answered(("7", '"r"', "7", '"r"'))
    # Nothing is left to ask.
    assert core.questions(root, group) == ()
    assert core.wait(root, [hold], []) == Answered(('"r"',))
    assert core.wait(root, [], []) == Answered(())
    assert not sent(core)


def test_a_group_waits_for_all_of_its_members():
    core, root = start()
    pay, ask = core.declare(root, "pay", "commit", '"a"'), core.observe(root, "ask", "[1]")
    core.wait(root, [pay, ask], [None])
    assert core.receive(answers(pb.Answer(result="1"), observations=[pb.Answer()])) == Blocked()
    assert core.answer(root, pay) is None


def test_the_first_failure_in_argument_order_counts():
    refused, unknown = pb.Answer(refusal="full"), pb.Answer(unknown="timed out")
    core, root = start()
    pay, ask = core.declare(root, "pay", "commit", '"a"'), core.observe(root, "ask", "[1]")
    core.wait(root, [ask, pay], [None])
    assert core.receive(answers(unknown, observations=[refused])) == Refused("full", observation=True)
    # The call has not looked at the unknown outcome yet.
    assert not core.pause(root)
    assert core.wait(root, [pay], []) == Unknown("timed out")
    assert core.pause(root)
    core.suspend(root)
    assert sent(core)[-1].end.paused


def test_a_caught_unknown_outcome_does_not_pause():
    core, root = start()
    known = core.recall(root, pb.Answer(unknown="timed out"))
    assert core.wait(root, [known], []) == Unknown("timed out")
    core.complete(root, '"later"')
    assert [fact.end.result for fact in sent(core)] == ['"later"']


def test_only_an_earned_commit_can_be_reversed():
    core, root = start()
    mine, theirs = (core.declare(root, "pay", "commit", raw) for raw in ('"a"', '"b"'))
    with pytest.raises(ProtocolError, match="unearned"):
        core.compensate(root, mine)
    core.wait(root, [mine, theirs], [])
    core.receive(answers(pb.Answer(result="1", acquired=True), pb.Answer(result="2")))
    for handle in (theirs, core.recall(root, pb.Answer(result="1", acquired=True))):
        with pytest.raises(ProtocolError, match="unearned"):
            core.compensate(root, handle)
    undo = core.compensate(root, mine)
    assert core.wait(root, [undo], []) is None
    compensate, fetch = sent(core)[-2:]
    assert compensate.compensate == 1 and list(fetch.fetch.effects) == [4]


def test_a_handle_belongs_to_its_call():
    core, root = start()
    pay = core.declare(root, "pay", "commit", '"a"')
    core.call(root, "acts", "[]")
    child = core.receive(found())
    assert isinstance(child, Enter)
    with pytest.raises(ProtocolError, match="different execution"):
        core.wait(child.call, [pay], [])
    inner = core.declare(child.call, "pay", "commit", '"b"')
    core.complete(child.call, "1")
    with pytest.raises(ProtocolError, match="different execution"):
        core.questions(root, [inner])


def test_a_timer_stops_a_call_until_its_time():
    core, root = start(read_at=41)
    assert not core.sleep(root, 41)
    assert core.sleep(root, 42)
    core.suspend(root)
    assert [fact.end.deadline_ms for fact in sent(core)] == [42]


@pytest.mark.parametrize(
    ("command", "message"),
    [
        (lambda core, call: core.read(call, "a.votes", "k"), "undeclared view"),
        (lambda core, call: core.read(call, "made", "k"), "undeclared view"),
        (lambda core, call: core.call(call, "root", "{}"), "undeclared call"),
        (lambda core, call: core.call(call, "acts", "[]", freeze=True), "cannot freeze acts"),
        (lambda core, call: core.observe(call, "other", "[]"), "unauthorized observation"),
        (lambda core, call: core.declare(call, "pay", "maintain", "1"), "unauthorized maintain"),
        (lambda core, call: core.declare(call, "other", "commit", "1"), "unauthorized commit"),
        (lambda core, call: core.declare(call, "pay", "other", "1"), "unauthorized other"),
        (lambda core, call: core.authorize(call, "pay", "commit", 1), "commit authority"),
        (lambda core, call: core.authorize(call, "hold", "maintain", 0), "positive delay"),
        (lambda core, call: core.wait(call, [core.observe(call, "ask", "[]")], []), "rules of each question"),
        (lambda core, call: core.read(call + 1, "a.rows", "k"), "not running"),
    ],
)
def test_a_refused_command_stages_nothing(command, message):
    core, root = start()
    with pytest.raises(ProtocolError, match=message):
        command(core, root)
    assert core.batch.count == 0
    core.complete(root, "1")
    assert len(sent(core)) == 1


def test_an_unknown_function_cannot_start():
    with pytest.raises(ProtocolError, match="unknown function: other"):
        Invocation(NAMES, "other", "{}")


def ask_nothing(core: Invocation, root: int):
    core.declare(root, "pay", "commit", "1")


def ask_a_group(core: Invocation, root: int):
    core.wait(root, [core.declare(root, "pay", "commit", "1")], [])
    with pytest.raises(ProtocolError, match="still open"):
        core.complete(root, "1")


def ask_a_call(core: Invocation, root: int):
    core.call(root, "child", "[1]")


def ask_a_freeze(core: Invocation, root: int):
    core.call(root, "child", "[1]", freeze=True)


def ask_in_a_circle(core: Invocation, root: int):
    core.call(root, "child", "[1]")
    child = core.receive(found())
    assert isinstance(child, Enter)
    core.call(child.call, "child", "[1]")


@pytest.mark.parametrize(
    ("ask", "frame", "message"),
    [
        (ask_nothing, values(), "nothing was asked"),
        (ask_a_group, None, "missing lookup response"),
        (ask_a_group, found(), "unexpected message"),
        (ask_a_group, pb.Frame(), "unexpected message"),
        (ask_a_group, answers(), "one answer for each member"),
        (ask_a_group, answers(pb.Answer(result="1"), pb.Answer(result="2")), "one answer for each member"),
        (ask_a_group, answers(observations=[pb.Answer(result="1")]), "one answer for each member"),
        (ask_a_call, values(), "unexpected message"),
        (ask_a_call, pb.Frame(found=pb.Found()), "missing call reference"),
        (ask_a_call, pb.Frame(found=pb.Found(reference=pb.Reference())), "missing call reference"),
        (ask_a_call, pb.Frame(found=pb.Found(result="4")), "missing call reference"),
        (ask_a_call, found(result="4", sealed=True), "unexpected sealed answer"),
        (ask_a_freeze, pb.Frame(found=pb.Found()), "missing call reference"),
        (ask_a_freeze, pb.Frame(found=pb.Found(result="4")), "missing call reference"),
        (ask_a_freeze, found(sealed=True), "unexpected sealed answer"),
        (ask_in_a_circle, found(), "itself with the same arguments"),
    ],
)
def test_a_bad_reply_ends_the_invocation(ask, frame, message):
    core, root = start()
    ask(core, root)
    with pytest.raises(ProtocolError, match=message) as first:
        core.receive(frame)
    reason, caught = str(first.value), weakref.ref(first.value)
    # Neither the exception nor what its catcher does to it reaches the core.
    first.value.args = ("changed",)
    del first
    gc.collect()
    assert caught() is None
    core.close()
    for command in (
        lambda: core.receive(frame),
        lambda: core.read(root, "a.rows", "k"),
        lambda: core.declare(root, "pay", "commit", "2"),
        lambda: core.pause(root),
        lambda: core.complete(root, "1"),
        lambda: core.suspend(root),
    ):
        with pytest.raises(ProtocolError) as again:
            command()
        assert str(again.value) == reason
        again.value.args = ("changed",)
    assert core.take() is None and not core.stopped(root)


def until(
    source: str = "a.votes", accept: str = "yes", release: dict[str, str] | None = None, timeout_ms: int | None = None
) -> pb.Until:
    release = {"no": "0"} if release is None else release
    return pb.Until(source=source, accept=accept, release=release, timeout_ms=timeout_ms)


def test_a_decision_ends_with_its_proposal():
    core, made = start("made")
    with pytest.raises(ProtocolError, match="clock"):
        core.clock(made)
    final = pb.Final(result="1", pending=until(release={"expired": "0"}, timeout_ms=5))
    assert core.decide(made, final) == Finished(1)
    assert sent(core) == [pb.Fact(end=pb.End(final=final))]
    # Every past deadline is the first one.
    core, ruled = start("ruled")
    core.decide(ruled, pb.Final(result="1", otherwise="0", deadline_ms=-7, rules=Rules()))
    assert sent(core)[0].end.final.deadline_ms == 1


def test_only_a_decision_ends_with_a_proposal():
    core, made = start("made")
    with pytest.raises(ProtocolError, match="a decision ends with a proposal"):
        core.complete(made, "1")
    assert core.decide(made, pb.Final(result="1")) == Finished(1)
    for fn in ("root", "child"):
        core, call = start(fn)
        with pytest.raises(ProtocolError, match="only a decision"):
            core.decide(call, pb.Final(result="1"))
        assert core.complete(call, "1") == Finished(1)


@pytest.mark.parametrize(
    ("fn", "final", "message"),
    [
        ("made", pb.Final(otherwise="0"), "otherwise"),
        ("ruled", pb.Final(), "otherwise"),
        ("made", pb.Final(deadline_ms=5), "deadline"),
        ("made", pb.Final(pending=until(source="a.rows")), "Review"),
        ("made", pb.Final(pending=until(source="a.other")), "Review"),
        ("made", pb.Final(pending=until(accept=" ")), "Review"),
        ("made", pb.Final(pending=until(accept="no")), "Review"),
        ("made", pb.Final(pending=until(release={"": "0"})), "Review"),
        ("made", pb.Final(pending=until(timeout_ms=5)), "Review"),
        ("made", pb.Final(pending=until(release={"expired": "0"}, timeout_ms=0)), "Review"),
        ("paged", pb.Final(pending=until()), "Review"),
    ],
)
def test_a_decision_needs_the_declared_shape(fn, final, message):
    core, call = start(fn)
    with pytest.raises(ProtocolError, match=message):
        core.decide(call, final)


def test_full_batches_wait_for_the_binding():
    core, root = start()
    for i in range(MAX_BATCH + 1):
        core.declare(root, "pay", "commit", str(i))
    batch = core.take()
    assert batch is not None and (batch.first, len(batch.facts)) == (1, MAX_BATCH)
    assert core.take() is None
    assert core.complete(root, "1") == Finished(MAX_BATCH + 2)
    batch = core.take()
    assert batch is not None and (batch.first, len(batch.facts)) == (MAX_BATCH + 1, 2)


def test_nothing_happens_after_the_end():
    core, root = start()
    core.complete(root, "1")
    with pytest.raises(ProtocolError, match="not running"):
        core.complete(root, "1")

    core, root = start()
    pay = core.declare(root, "pay", "commit", "1")
    core.wait(root, [pay], [])
    core.close()
    core.close()
    assert core.take() is None and core.answer(root, pay) is None
    with pytest.raises(ProtocolError, match="closed"):
        core.receive(answers(pb.Answer(result="1")))
    with pytest.raises(ProtocolError, match="closed"):
        core.complete(root, "1")
