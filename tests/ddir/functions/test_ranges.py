"""Each range rule has a trace that breaks it and a nearby trace that is valid.

A loop covers [0,1), [1,2), [2,4) and so on. A fresh range wider than one runs its left half, then its
right half if the left continues. The state at position i is the string i, so a range that starts
anywhere else in the computation is easy to recognize.
"""

import asyncio
from collections.abc import Iterator
from typing import Any, NamedTuple

import pytest

from mz_workflows.runtime.codec import Change, Update
from mz_workflows.runtime.inputs import BoundaryInput
from mz_workflows.sdk.spans import Span

from .harness import check, swap


class Range(NamedTuple):
    span: tuple
    # A fresh range that ran its halves reports no boundary. The dataflow derives it from the last one.
    boundary: BoundaryInput = BoundaryInput(0, 0, "")
    children: "Sites" = ()
    cached: bool = False
    # The worker ran out of budget before it could start this range.
    gap: bool = False


# A site without a range.
SKIP = None
# Each trace holds the calls of one ticket. A call lists its sites in order.
type Sites = tuple[Range | None, ...]
type Trace = tuple[Sites, ...]

FIELDS = tuple(Span.__annotations__)
LOOP = Span("fn", "next", "path", "pages", "0", "null", 1, 0, 1, "0")


def span(lo: int, width: int = 1) -> tuple:
    return tuple({**vars(LOOP), "lo": lo, "width": width, "state": str(lo)}.values())


def alter(target: Range, **fields: Any) -> Range:
    return target._replace(span=tuple(fields.get(f, v) for f, v in zip(FIELDS, target.span, strict=True)))


def leaf(lo: int) -> Range:
    return Range(span(lo), BoundaryInput(0, lo + 1, str(lo + 1)))


def cached(lo: int, width: int) -> Range:
    return Range(span(lo, width), BoundaryInput(0, lo + width, str(lo + width)), cached=True)


def stop(target: Range) -> Range:
    return target._replace(boundary=target.boundary._replace(stopped=1))


def suspend(target: Range) -> Range:
    return target._replace(boundary=BoundaryInput(0, 0, ""))


def halves(lo: int, width: int, *children: Range | None) -> Range:
    return Range(span(lo, width), children=children)


def rows(ticket: int, trace: Trace, diff: int) -> Iterator[Change]:
    def visit(caller: str, ranges: Sites) -> Iterator[Change]:
        for position, r in enumerate(ranges):
            if r is SKIP:
                continue
            handle = f"{caller}/{position}"
            at = (ticket, handle)
            yield "citations", Update(at, (caller, position, position), diff)
            yield "cached" if r.cached else "fresh", Update(at, (r.span, tuple(r.boundary)), diff)
            if not r.cached:
                end = (("$span", ""), ("", 0, int(r.gap)), len(r.children), 0)
                yield "ends", Update(at, (0, end), diff)
                yield from visit(handle, r.children)

    for i, ranges in enumerate(trace):
        yield from visit(f"call{i}", ranges)


class Rule(NamedTuple):
    violation: Trace
    repair: Trace
    # Some faults leave two witnesses. For example, a misplaced range is both a missing
    # continuation and an unexplained one.
    errors: int = 1


def loop(*rest: Range | None) -> Trace:
    """One call whose loop covers [0,2) and then runs the given ranges."""
    return ((leaf(0), leaf(1), *rest),)


def ending(target: Range, state: str) -> Range:
    return target._replace(boundary=target.boundary._replace(state=state))


only = stop(leaf(0))
inner = alter(only, name="inner", depth=2)
whole = loop(halves(2, 2, leaf(2), stop(leaf(3))))
short = loop(halves(2, 2, stop(leaf(2))))

RULES = {
    # Where a loop starts.
    "a loop starts with one iteration": Rule(((stop(cached(0, 2)),),), ((only,),)),
    "a loop starts in its initial state": Rule(((alter(only, state="1"),),), ((only,),)),
    "a call uses a loop name once": Rule(((only, only),), ((only, alter(only, name="other")),)),
    "a loop inside a transition follows the rules": Rule(
        ((only._replace(children=(alter(inner, state="1"),)),),), ((only._replace(children=(inner,)),),)
    ),
    # How a loop continues.
    "a continuing range needs the next one": Rule(((leaf(0),),), ((leaf(0), stop(leaf(1))),)),
    "a stop ends the loop": Rule(((only, stop(leaf(1))),), ((only,),)),
    "a suspension ends the loop": Rule(((suspend(leaf(0)), stop(leaf(1))),), ((suspend(leaf(0)),),)),
    "the next range takes the next site": Rule(((leaf(0), SKIP, stop(leaf(1))),), ((leaf(0), stop(leaf(1))),), 2),
    # How a range divides.
    "a wide range divides unless it reports a gap": Rule(loop(halves(2, 2)), loop(halves(2, 2)._replace(gap=True)), 2),
    "a range needs its left half": Rule(loop(halves(2, 2, SKIP, stop(leaf(3)))), whole, 2),
    "a range needs its right half": Rule(loop(halves(2, 2, leaf(2), SKIP)), whole, 2),
    "a continuing left half cannot be the last": Rule(loop(halves(2, 2, leaf(2))), whole, 2),
    "a stopped left half is the last": Rule(loop(halves(2, 2, stop(leaf(2)), stop(leaf(3)))), short, 2),
    "a suspended left half is the last": Rule(
        loop(halves(2, 2, suspend(leaf(2)), stop(leaf(3)))), loop(halves(2, 2, suspend(leaf(2)))), 2
    ),
    # A boundary passes from the last half to its parent at every level.
    "a right half starts where a deep left half ended": Rule(
        loop(
            halves(2, 2, leaf(2), leaf(3)),
            halves(4, 4, halves(4, 2, leaf(4), ending(leaf(5), "x")), stop(cached(6, 2))),
        ),
        loop(halves(2, 2, leaf(2), leaf(3)), halves(4, 4, halves(4, 2, leaf(4), leaf(5)), stop(cached(6, 2)))),
    ),
    # Two calls can run the same range.
    "equal ranges have equal boundaries": Rule(
        ((only,), (ending(only, "x"),)),
        ((only,), (only,)),
    ),
    "a divided range agrees with its cached copy": Rule(
        whole + loop(ending(stop(cached(2, 2)), "x")), whole + loop(stop(cached(2, 2)))
    ),
}

# Ranges in one loop agree on every field. The other cases use values that differ only by position,
# so each field needs its own mismatch. A cached range keeps a wrong width from dividing.
for name in FIELDS:
    wrong = {name: {"depth": 2, "lo": 5, "width": 4}.get(name, "x")}
    second, left, right = (alter(stop(leaf(i))._replace(cached=True), **wrong) for i in (1, 2, 3))
    RULES[f"the next range keeps the {name}"] = Rule(((leaf(0), second),), ((leaf(0), stop(leaf(1))),), 2)
    RULES[f"a left half keeps the {name}"] = Rule(loop(halves(2, 2, left)), short)
    RULES[f"a right half keeps the {name}"] = Rule(loop(halves(2, 2, leaf(2), right)), whole)


@pytest.mark.parametrize("rule", RULES)
def test_rule(rule):
    violation, repair, errors = RULES[rule]
    arrive, trade = swap(rows, violation, repair)
    asyncio.run(
        check(
            "ranges",
            ("traversal", "validation"),
            (arrive, {"errors": [Update(1, (), errors)]}),
            (trade, {"errors": [Update(2, (), errors)]}),
        )
    )
