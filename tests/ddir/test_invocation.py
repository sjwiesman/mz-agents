"""Map each choice of a worker or a provider to one typed fact, and give a reason for each broken rule."""

import asyncio
from typing import Any

import pytest

from mz_workflows import App, Ctx
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import NONE, Tagged, Update, checked, optional, some
from mz_workflows_runtime.engine import INPUTS, output_batches, program
from mz_workflows_runtime.inputs import (
    VALIDATION_ERROR,
    CallEnd,
    DeclarationInput,
    DeclarationSite,
    EndSite,
    FaultSite,
    Handle,
    Invocation,
    ObservationResult,
    ObservationSite,
    Operation,
    Outcome,
    Question,
    Read,
    ReadResult,
    Reason,
    RowAnswer,
    UseResult,
    UseSite,
    ValidationError,
)
from mz_workflows_runtime.invocation import SHOWN, answer, decision, ending, explain, observed, read, used, values
from mz_workflows_runtime.providers import Answer
from mz_workflows_runtime.server import Tail, pulse, server
from tests.protocol.relay import Relay
from tests.protocol.test_contract import Row

OWNER = ("quote", "A")


def record(outcome: Tagged, owner=None):
    return Answer("op", outcome, optional(owner))


@pytest.mark.parametrize(
    "end, expected",
    [
        (pb.End(result="null"), CallEnd.RETURNED("null")),
        (pb.End(result=""), CallEnd.RETURNED("")),
        (pb.End(final=pb.Final()), CallEnd.DECIDED()),
        (pb.End(suspended=True), CallEnd.STOPPED()),
        (pb.End(deadline_ms=7), CallEnd.TIMER(7)),
        (pb.End(gap=True), CallEnd.WORK_LIMIT()),
        (pb.End(step=True), CallEnd.FREEZE()),
        (pb.End(paused=True), CallEnd.PAUSE()),
    ],
)
def test_each_terminal_has_a_variant(end, expected):
    assert ending(end) == expected


def test_every_terminal_of_the_protocol_is_covered():
    message: Any = pb.End.DESCRIPTOR
    terminals = {field.name for field in message.oneofs_by_name["outcome"].fields}
    assert terminals == {"result", "final", "suspended", "deadline_ms", "gap", "step", "paused"}
    assert len(terminals) == len(CallEnd)


@pytest.mark.parametrize(
    "end", [pb.End(), pb.End(suspended=False), pb.End(gap=False), pb.End(step=False), pb.End(paused=False)]
)
def test_a_terminal_that_says_nothing_is_refused(end):
    """The relay refuses it as well, before it stages anything."""
    with pytest.raises(ProtocolError):
        ending(end)
    app = App("ends")
    orders = app.view("app.orders", "id", Row)

    @app.workflow(over=orders)
    async def quote(ctx: Ctx, row: Row) -> int:
        return 1

    async def run():
        relay = Relay(app, pb.Invoke(fn="quote", owner="quote:A", args='{"qty":1}'))
        with pytest.raises(ProtocolError):
            await relay.stream.batch(pb.Batch(first=1, facts=[pb.Fact(end=end)]))
        assert not relay.stream.rows

    asyncio.run(run())


@pytest.mark.parametrize(
    "found, use, observation, reply",
    [
        (None, UseResult.UNANSWERED(), ObservationResult.NO_ANSWER(), pb.Answer()),
        (
            record(Outcome.SUCCESS("null")),
            UseResult.OBTAINED("op"),
            ObservationResult.ANSWERED(Outcome.SUCCESS("null")),
            pb.Answer(result="null"),
        ),
        (
            record(Outcome.REFUSAL("")),
            UseResult.DECLINED("op"),
            ObservationResult.ANSWERED(Outcome.REFUSAL("")),
            pb.Answer(refusal=""),
        ),
    ],
    ids=["none", "success", "empty refusal"],
)
def test_answers(found, use, observation, reply):
    assert used(found, OWNER) == use
    assert observed(found) == observation
    sent = pb.Answer()
    answer(sent, found)
    # An empty refusal is still a refusal, and presence is what distinguishes it from no answer.
    assert sent == reply and sent.WhichOneof("terminal") == reply.WhichOneof("terminal")


def test_only_the_owner_of_a_success_acquires_it():
    assert used(record(Outcome.SUCCESS('"r"'), OWNER), OWNER) == UseResult.ACQUIRED(("op", '"r"'))
    assert used(record(Outcome.SUCCESS('"r"'), ("quote", "B")), OWNER) == UseResult.OBTAINED("op")
    for outcome in (Outcome.REFUSAL, Outcome.UNFIT, Outcome.UNKNOWN):
        with pytest.raises(ProtocolError, match="only a success"):
            used(record(outcome(""), OWNER), OWNER)


def test_an_observation_has_a_definitive_answer():
    lost = record(Outcome.UNKNOWN("lost"))
    assert used(lost, OWNER) == UseResult.IN_DOUBT("op")
    sent = pb.Answer()
    answer(sent, lost)
    assert sent == pb.Answer(unknown="lost")
    with pytest.raises(ProtocolError, match="unknown outcome"):
        observed(lost)


@pytest.mark.parametrize(
    "row, blocked, expected, reply",
    [
        (None, False, ReadResult.MISSING(), pb.Values(read_id=3)),
        (None, True, ReadResult.BLOCKED(), pb.Values(read_id=3, blocked=True)),
        (RowAnswer(1, ""), False, ReadResult.BLOCKED(), pb.Values(read_id=3, blocked=True)),
        (RowAnswer(0, "null"), False, ReadResult.PRESENT("null"), pb.Values(read_id=3, payload="null")),
    ],
    ids=["missing", "blocked source", "blocked row", "null"],
)
def test_reads(row, blocked, expected, reply):
    result = read(row, blocked=blocked)
    assert result == expected
    sent = values(2, result)
    assert sent == reply and sent.HasField("payload") == (expected.lane == ReadResult.PRESENT.value)


def test_the_options_of_a_decision_keep_their_presence():
    """A zero and an empty text that a worker sent differ from terms that it left out."""
    assert decision("d", 1, pb.Final()) == ("d", 1, NONE, NONE)
    empty = pb.Final(otherwise="", deadline_ms=0, pending=pb.Until(timeout_ms=0))
    assert decision("d", 0, empty) == ("d", 0, some(("", some(0))), some(("", "", some(0))))
    # JSON null is an answer to a shortage.
    assert decision("d", 1, pb.Final(otherwise="null")) == ("d", 1, some(("null", NONE)), NONE)
    review = pb.Final(pending=pb.Until(source="votes", accept="yes"))
    assert decision("d", 1, review) == ("d", 1, NONE, some(("votes", "yes", NONE)))
    # Without a shortage there would be nothing to settle for.
    with pytest.raises(ProtocolError, match="deadline"):
        decision("d", 1, pb.Final(deadline_ms=9))


# Each reply below breaks one rule. All payloads contain SECRET, which no message may repeat.
SECRET = "SECRET"
ROOT, FIRST, SECOND = Handle.ROOT_HANDLE(), Handle.CHILD_HANDLE("1"), Handle.CHILD_HANDLE("2")
QUOTE, TRIP = Question.ROOT("quote"), Question.HELPER(("trip", SECRET))
DONE_WELL, STOPPED = CallEnd.RETURNED(f'"{SECRET}"'), CallEnd.STOPPED()
TAKEN, SEEN, LOST = UseResult.ACQUIRED(("op", SECRET)), UseResult.OBTAINED("op"), UseResult.DECLINED("op")
HERE, WHOLE = FaultSite.IN_CALL(ROOT), FaultSite.WHOLE_REPLY()


def end(size, how=DONE_WELL, question=QUOTE, call=ROOT):
    return "end", call, EndSite(question, how, size)


def link(position, child="1", first=None):
    return "link", ROOT, (position, child, position if first is None else first)


def fetched(position, result):
    return "read", ROOT, Read(position, "prices", SECRET, result)


def asked(position, group, result=None):
    """An observation without a result is pending."""
    found = ObservationResult.ANSWERED(Outcome.SUCCESS(SECRET)) if result else ObservationResult.NO_ANSWER()
    request = DeclarationInput(Operation.OBSERVE(), "ask", "", SECRET, NONE)
    return "observation", ROOT, (group, ObservationSite(position, f"ask{position}", request, found))


def declared(position, name="pay", call=ROOT, resource=None):
    request = DeclarationInput(Operation.COMMIT(), name, "", SECRET, NONE)
    return "intent", call, DeclarationSite(position, resource or f"r{position}", request)


def use(position, declaration, result, group=None, call=ROOT):
    return "use", call, (group or (position, 1), UseSite(position, declaration, result))


def saga(*steps):
    """A call to a saga that takes these actions in order. An undo names the position that it reverses."""
    rows = [link(0)]
    for i, (name, forward, result) in enumerate(steps):
        rows.append(declared(2 * i, name, FIRST))
        if forward is not None:
            rows.append(("reverse", FIRST, (2 * i, forward)))
        rows.append(use(2 * i + 1, 2 * i, result, call=FIRST))
    return [*rows, end(2 * len(steps), question=TRIP, call=FIRST), end(1)]


def at(position, call=ROOT):
    return FaultSite.AT_POSITION((call, position))


BLOCKED = ReadResult.BLOCKED()
PAID, BOOKED, REFUSED_SHIP = ("pay", None, TAKEN), ("book", None, TAKEN), ("ship", None, LOST)
BROKEN: list[tuple[Any, Any, Any]] = [
    (Reason.WRONG_ROOT, HERE, [end(0, question=Question.ROOT("other"))]),
    (Reason.MISSING_END, FaultSite.IN_CALL(Handle.CHILD_HANDLE(SECRET)),
     [("read", Handle.CHILD_HANDLE(SECRET), Read(0, "prices", "West", ReadResult.MISSING())), end(0)]),
    (Reason.UNKNOWN_CALL, at(1), [link(0), end(0, question=TRIP, call=FIRST), link(1, "1", 5), end(2)]),
    (Reason.UNFINISHED_CALL, at(0), [link(0, SECRET), end(1)]),
    (Reason.UNATTACHED_CALL, FaultSite.IN_CALL(FIRST), [end(0, question=TRIP, call=FIRST), end(0)]),
    (Reason.CONFLICTING_ANSWERS, WHOLE,
     [link(0), end(0, question=TRIP, call=FIRST), link(1, "2"),
      end(0, CallEnd.RETURNED("2"), TRIP, SECOND), end(2)]),
    (Reason.WRONG_GROUP_SIZE, at(0), [asked(0, (0, 2), True), end(2)]),
    (Reason.MISPLACED_MEMBER, at(5), [asked(0, (0, 2), True), asked(5, (0, 2), True), end(2)]),
    (Reason.REPEATED_MEMBER, at(0),
     [asked(0, (0, 2), True), asked(0, (0, 2), True), end(2)]),
    (Reason.WORK_AFTER_WAIT, at(0), [asked(0, (0, 1)), end(2, STOPPED)]),
    (Reason.PARTIAL_ANSWER, at(1), [asked(0, (0, 2)), asked(1, (0, 2), True), end(2, STOPPED)]),
    (Reason.NEEDLESS_HIDING, at(1), [asked(0, (0, 2), True), ("hidden", ROOT, ((0, 2), 1)), end(2)]),
    (Reason.UNPAIRED_ACTION, FaultSite.IN_CALL(FIRST),
     [link(0), declared(0, call=FIRST), end(1, question=TRIP, call=FIRST), end(1)]),
    (Reason.UNEARNED_REVERSAL, at(2, FIRST), saga(PAID, ("unpay", 0, SEEN))),
    (Reason.ACTION_AFTER_REFUSAL, at(2, FIRST), saga(("pay", None, LOST), ("book", None, SEEN))),
    (Reason.WRONG_REVERSAL_ORDER, at(8, FIRST),
     saga(PAID, BOOKED, REFUSED_SHIP, ("unpay", 0, SEEN), ("unbook", 2, SEEN))),
    (Reason.SKIPPED_REVERSAL, at(2, FIRST), saga(PAID, BOOKED, REFUSED_SHIP, ("unpay", 0, LOST))),
    (Reason.REVERSAL_AFTER_REFUSAL, at(8, FIRST),
     saga(PAID, BOOKED, REFUSED_SHIP, ("unbook", 2, LOST), ("unpay", 0, SEEN))),
    (Reason.MISSING_REVERSAL, at(0, FIRST), saga(PAID, REFUSED_SHIP)),
    (Reason.REPEATED_RESOURCE, HERE, [declared(0, resource="r"), declared(1, resource="r"), end(2)]),
    (Reason.UNKNOWN_DECLARATION, at(1), [use(1, 0, SEEN), end(2)]),
    (Reason.EARLY_USE, at(0), [use(0, 1, SEEN), declared(1), end(2)]),
    (Reason.REPEATED_WAIT, at(0),
     [declared(0), *(use(i, 0, UseResult.UNANSWERED(), (1, 2)) for i in (1, 2)), end(3, STOPPED)]),
    (Reason.WORK_AFTER_STOP, at(0), [fetched(0, BLOCKED), end(2, STOPPED)]),
    (Reason.UNEXPLAINED_STOP, HERE, [end(0, STOPPED)]),
    (Reason.SEVERAL_STOPS, HERE,
     [fetched(0, BLOCKED), ("read", ROOT, Read(0, "prices", "East", BLOCKED)), end(1, STOPPED)]),
    *((Reason.UNREPORTED_STOP, HERE, [fetched(0, BLOCKED), end(1, how)])
      for how in (DONE_WELL, CallEnd.DECIDED(), CallEnd.TIMER(10**15), CallEnd.WORK_LIMIT())),
    (Reason.INVALID_TIMER, HERE, [end(0, CallEnd.TIMER(0))]),
    (Reason.FREEZE_WITHOUT_CALL, HERE, [end(0, CallEnd.FREEZE())]),
    (Reason.PAUSE_WITHOUT_DOUBT, HERE, [declared(0), use(1, 0, LOST), end(2, CallEnd.PAUSE())]),
    (Reason.UNKNOWN_READ, at(1), [("reread", ROOT, (1, 0)), end(2)]),
]  # fmt: skip


async def installed(db, slots=1):
    await db.advance(
        [
            ("bindings", Update("orders", ("quote", "@quote"))),
            ("sagas", Update("trip")),
            ("inverses", Update("unpay", ("pay", "null"))),
            ("inverses", Update("unbook", ("book", "null"))),
            *(("slots", Update(i)) for i in range(1, slots + 1)),
            *(("rows", Update(("orders", key), "1")) for key in "AB"[:slots]),
        ],
        10,
    )


def test_each_broken_rule_has_a_reason_and_a_place():
    async def run():
        async with server(program(1), INPUTS) as db:
            await installed(db)
            seen = set()

            async def reply(rows, count=None):
                """Finish the current run with these facts. The slot must come back once, for a new run."""
                [job] = await db.peek("evaluate", db.epoch)
                assert job.value == (OWNER, Invocation.RUN_WORKFLOW("1"))
                facts = [
                    (name, Update(job.key, (i, *rest) if len(rest) == 2 else rest[0]))
                    for i, (name, *rest) in enumerate(rows, 1)
                ]
                await db.stage(facts)
                epoch = db.epoch + 1
                await db.advance(pulse("finish", job.key, (1, count or len(rows)), epoch), epoch)
                [again] = await db.peek("evaluate", epoch)
                assert again.key == (1, epoch) and again.diff == 1
                for output in ("live", "service", "reuse"):
                    assert not await db.peek(output, epoch), output
                found = await db.peek("invalid", epoch)
                assert all(row.key == 1 and row.diff == 1 for row in found)
                assert SECRET not in explain(found)
                errors = [ValidationError(*checked(VALIDATION_ERROR, row.value)) for row in found]
                seen.update(Reason.of(error.reason) for error in errors)
                return errors

            for reason, site, rows in BROKEN:
                assert await reply(rows) == [ValidationError(reason(), site)], reason

            # An ordinal is a number of its own, so these replies set theirs.
            first = Read(0, "prices", "West", ReadResult.MISSING())
            twice = [("read", (1, ROOT, first)), ("read", (1, ROOT, first)), ("end", (3, *end(1)[1:]))]
            assert await reply(twice) == [ValidationError(Reason.DUPLICATE_FACT(), FaultSite.AT_FACT(1))]
            outside = [("read", (1, ROOT, first)), ("end", (3, *end(1)[1:]))]
            assert await reply(outside) == [ValidationError(Reason.FACT_OUT_OF_RANGE(), FaultSite.AT_FACT(3))]
            assert await reply([end(0)], count=2) == [ValidationError(Reason.WRONG_FACT_COUNT(), WHOLE)]

            # Every reason survives, but the ticket is excluded and the slot released just once.
            errors = await reply(
                [fetched(0, BLOCKED), link(1, SECRET), declared(2), declared(3, resource="r2"), end(9)]
            )
            assert {Reason.of(error.reason) for error in errors} == {
                Reason.UNFINISHED_CALL,
                Reason.REPEATED_RESOURCE,
                Reason.WORK_AFTER_STOP,
                Reason.UNREPORTED_STOP,
            }
            assert seen == set(Reason) - {Reason.DUPLICATE_FINISH, Reason.SHARED_TICKET}

    asyncio.run(run())


def test_two_runs_cannot_share_a_ticket():
    async def run():
        async with server(program(2), INPUTS) as db:
            await installed(db, slots=2)
            jobs = [row.key for row in await db.peek("evaluate", 10)]
            assert len(jobs) == 2
            await db.advance([row for job in jobs for row in pulse("finish", job, (4, 1), 11)], 11)
            errors = {row.value for row in await db.peek("invalid", 11) if row.key == 4}
            assert (Reason.SHARED_TICKET(), WHOLE) in errors
            # Both slots come back, once each.
            assert {row.key: row.diff for row in await db.peek("evaluate", 11)} == {(1, 11): 1, (2, 11): 1}

    asyncio.run(run())


def test_the_pump_reports_reasons_without_payloads():
    def row(ticket, reason, site, diff=1):
        return Update(ticket, ValidationError(reason(), site), diff, 20)

    forged = FaultSite.IN_CALL(Handle.CHILD_HANDLE(SECRET))
    rows = [
        row(3, Reason.WRONG_FACT_COUNT, WHOLE),
        row(3, Reason.PARTIAL_ANSWER, at(2, Handle.CHILD_HANDLE("5"))),
        row(2, Reason.UNATTACHED_CALL, forged),
        row(2, Reason.DUPLICATE_FACT, FaultSite.AT_FACT(4)),
        row(1, Reason.INVALID_TIMER, HERE, -1),
    ]
    with pytest.raises(ProtocolError) as error:
        list(output_batches({"invalid": Tail(21, rows)}, 20))
    assert str(error.value) == (
        "invalid invocation facts at 20: ticket 2: duplicate fact at fact 4; "
        "ticket 2: unattached call in a call; ticket 3: wrong fact count; "
        "ticket 3: partial answer in call 5 at position 2"
    )
    # A rejection leaves the output at the next timestamp. That is not another error.
    retracted = [row(1, Reason.INVALID_TIMER, HERE, -1)]
    assert list(output_batches({"invalid": Tail(21, retracted)}, 20)) == [(20, {})]
    many = [row(i, Reason.INVALID_TIMER, HERE) for i in range(1, SHOWN + 3)]
    assert explain(many).count("invalid timer") == SHOWN and explain(many).endswith("; and 2 more")
