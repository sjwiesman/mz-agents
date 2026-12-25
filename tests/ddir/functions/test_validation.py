import asyncio

from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.inputs import (
    CallEnd,
    EndSite,
    FaultSite,
    Handle,
    Invocation,
    Question,
    Reason,
    UseResult,
    UseSite,
    ValidationError,
)

from .harness import check

ROOT, CHILD = Handle.ROOT_HANDLE(), Handle.CHILD_HANDLE("h1")


def fault(reason, site):
    return Update(3, ValidationError(reason(), site))


def test_wait_requires_all_answers_or_none():
    call = (3, CHILD)
    group = (call, (2, 3))
    pending = UseSite(3, 0, UseResult.UNANSWERED())
    answered = UseSite(2, 1, UseResult.ACQUIRED(("book", '"ok"')))
    end = EndSite(Question.HELPER(("price", "west")), CallEnd.STOPPED(), 5)

    def at(position):
        return FaultSite.AT_POSITION((CHILD, position))

    leaked = [fault(Reason.PARTIAL_ANSWER, at(2))]
    asyncio.run(
        check(
            "waits",
            ("traversal", "validation"),
            (
                [
                    ("ends", Update(call, (6, end))),
                    ("hidden", Update(group, 2)),
                    ("effects", Update(group, pending)),
                    ("hidden", Update(group, 4)),
                ],
                {"awaits": [Update(call)], "errors": []},
            ),
            (
                [("hidden", Update(group, 2, -1)), ("effects", Update(group, answered))],
                {"awaits": [Update(call)], "errors": leaked},
            ),
            (
                [("effects", Update(group, answered, -1)), ("effects", Update(group, pending._replace(position=2)))],
                {"awaits": [Update(call)], "errors": []},
            ),
            (
                [("hidden", Update(group, 4, -1))],
                {"awaits": [Update(call)], "errors": [fault(Reason.WRONG_GROUP_SIZE, at(2))]},
            ),
        )
    )


def test_every_terminal_answer_ends_a_wait():
    """A refusal and an unknown outcome are as final as a success, so none can sit next to a missing one."""
    call = (3, ROOT)
    group = (call, (0, 2))
    missing = UseSite(1, 0, UseResult.UNANSWERED())
    end = EndSite(Question.ROOT("quote"), CallEnd.STOPPED(), 2)
    leaked = [fault(Reason.PARTIAL_ANSWER, FaultSite.AT_POSITION((ROOT, 0)))]
    answers = [
        UseSite(0, 0, result)
        for result in (UseResult.OBTAINED("op"), UseResult.DECLINED("op"), UseResult.IN_DOUBT("op"))
    ]
    first = [("ends", Update(call, (3, end))), ("effects", Update(group, missing))]
    steps = []
    for i, answer in enumerate(answers):
        replaced = [("effects", Update(group, answers[i - 1], -1))] if i else first
        # Only the operation differs between these answers, so the error stays the same.
        steps.append(
            ([*replaced, ("effects", Update(group, answer))], {"awaits": [Update(call)], "errors": leaked}),
        )
    asyncio.run(check("waits", ("traversal", "validation"), *steps))


def test_stream_needs_each_ordinal_once():
    call = (3, ROOT)
    owner, job = ("quote", "A"), Invocation.RUN_WORKFLOW("order")
    end = EndSite(Question.ROOT("quote"), CallEnd.RETURNED('"ok"'), 2)
    assignments = [Update(3, (owner, job))]
    twice, short = fault(Reason.DUPLICATE_FACT, FaultSite.AT_FACT(1)), Reason.WRONG_FACT_COUNT
    initial = [
        ("closing", Update((1, 7), (3, 3, owner, job))),
        ("ends", Update(call, (3, end))),
        ("facts", Update(call, (1, ()), 2)),
        ("facts", Update(call, (3, ()))),
    ]
    asyncio.run(
        check(
            "stream",
            ("traversal", "validation"),
            (initial, {"errors": [twice], "assignments": assignments}),
            (
                [("facts", Update(call, (1, ()), -1)), ("facts", Update(call, (4, ())))],
                {"errors": [fault(Reason.FACT_OUT_OF_RANGE, FaultSite.AT_FACT(4))], "assignments": assignments},
            ),
            (
                [("facts", Update(call, (4, ()), -1)), ("facts", Update(call, (2, ())))],
                {"errors": [], "assignments": assignments},
            ),
            (
                [("facts", Update(call, (2, ()), -1))],
                {"errors": [fault(short, FaultSite.WHOLE_REPLY())], "assignments": assignments},
            ),
        )
    )


def test_a_repair_answers_the_question_it_was_assigned():
    """A helper that ran as a workflow, or with other arguments, has the wrong root."""
    call, owner = (3, ROOT), ("quote", "A")
    job = Invocation.RUN_HELPER(("price", "4"))
    wrong = [fault(Reason.WRONG_ROOT, FaultSite.IN_CALL(ROOT))]
    assignments = [Update(3, (owner, job))]

    def ends(question, diff=1):
        return "ends", Update(call, (1, EndSite(question, CallEnd.RETURNED("8"), 0)), diff)

    asked, other, root = Question.HELPER(("price", "4")), Question.HELPER(("price", "5")), Question.ROOT("price")
    asyncio.run(
        check(
            "stream",
            ("traversal", "validation"),
            (
                [("closing", Update((1, 7), (3, 1, owner, job))), ("facts", Update(call, (1, ()))), ends(asked)],
                {"errors": [], "assignments": assignments},
            ),
            ([ends(asked, -1), ends(other)], {"errors": wrong, "assignments": assignments}),
            ([ends(other, -1), ends(root)], {"errors": wrong, "assignments": assignments}),
        )
    )
