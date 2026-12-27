import asyncio

from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.inputs import NodeInput

from .harness import check


def test_wait_requires_all_answers_or_none():
    call = (3, "h1")
    group = (call, (2, 3))
    pending = (3, 0, "", 0, "")
    answered = (2, 1, "book", 1, "ok")
    end = (("price", "west"), NodeInput("", 0, 0), 5, 0)
    waiting = {"awaits": [Update(call)], "errors": []}
    invalid = {"awaits": [Update(call)], "errors": [Update(3)]}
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
                waiting,
            ),
            ([("hidden", Update(group, 2, -1)), ("effects", Update(group, answered))], invalid),
            ([("effects", Update(group, answered, -1)), ("effects", Update(group, (2, 1, "", 0, "")))], waiting),
            ([("hidden", Update(group, 4, -1))], invalid),
        )
    )


def test_stream_needs_each_ordinal_once():
    call = (3, "")
    end = (("quote", ""), NodeInput("ok", 0, 0), 2, 0)
    invalid = {"errors": [Update(3)]}
    initial = [
        ("closing", Update((1, 7), (3, 3, ("quote", "A"), ("quote", "order")))),
        ("ends", Update(call, (3, end))),
        ("facts", Update(call, (1, ()), 2)),
        ("facts", Update(call, (3, ()))),
    ]
    asyncio.run(
        check(
            "stream",
            ("traversal", "validation"),
            (initial, invalid),
            ([("facts", Update(call, (1, ()), -1)), ("facts", Update(call, (4, ())))], invalid),
            ([("facts", Update(call, (4, ()), -1)), ("facts", Update(call, (2, ())))], {"errors": []}),
        )
    )
