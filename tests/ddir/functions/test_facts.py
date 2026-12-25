import asyncio

from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.inputs import Question

from .harness import check


def test_new_call_can_drop_all_actions_without_affecting_another_owner():
    a = (("quote", "A17"), Question.HELPER(("price", "West")))
    b = (("quote", "B9"), Question.HELPER(("price", "West")))
    asyncio.run(
        check(
            "facts",
            ("facts",),
            (
                [("prior", Update(a, 60, 2)), ("prior", Update(b, 10)), ("keep", Update(a)), ("keep", Update(b))],
                {"rows": [Update(a, 60, 2), Update(b, 10)]},
            ),
            ([("touched", Update(a))], {"rows": [Update(b, 10)]}),
            ([("fresh", Update(a, 35))], {"rows": [Update(a, 35), Update(b, 10)]}),
            ([("keep", Update(a, (), -1))], {"rows": [Update(b, 10)]}),
        )
    )


def test_only_the_last_path_retracts_the_carried_value():
    all_nodes = [Update(i, 7) for i in [1, 2, 3, 4]]
    asyncio.run(
        check(
            "graph",
            ("traversal",),
            (
                [("seeds", Update(1, 7))] + [("edges", Update(a, b)) for a, b in [(1, 2), (1, 3), (2, 4), (3, 4)]],
                {"reached": all_nodes},
            ),
            ([("edges", Update(2, 4, -1))], {"reached": all_nodes}),
            ([("edges", Update(3, 4, -1))], {"reached": all_nodes[:-1]}),
        )
    )
