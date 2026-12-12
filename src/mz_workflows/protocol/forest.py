"""Immutable forests of replay blocks.

A completed run of a reactive loop's transitions is a sequence of leaves, one per transition, stored as
adjacent power-of-two blocks. A leaf covers [i, i+1). A parent joins two adjacent, equal-size blocks
whose left one is aligned to the parent's size, when the left block's output is the right block's input
and the left block does not stop. A forest covering [0, n) built by appending has at most one root per
set bit of n, and n appends build fewer than 2n blocks.

Every block carries its interval, the ID of the state entering it, the ID of the state leaving it, whether
its last transition stopped, and whether any transition in it must run on every execution (`force`). A
leaf also carries its direct dependencies and the root covers of the loops nested in it. A block's ID
covers all of that, so two blocks with one ID are the same computation.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from mz_workflows.protocol.framed import ABSENT, Ref, digest

Cover = tuple["Block", ...]
"""Blocks covering an interval in order, with no gaps."""


@dataclass(frozen=True, slots=True)
class Dep:
    """A direct dependency of a leaf: a key and the value the transition saw, `ABSENT` when it had none."""

    key: str
    value: Any = ABSENT

    def wire(self) -> list[Any]:
        return [self.key, self.value is not ABSENT, None if self.value is ABSENT else self.value]


@dataclass(frozen=True, slots=True)
class Block:
    """One immutable block. Leaves have `deps` and `children`; internal blocks have `left` and `right`."""

    bid: str
    seed: str
    lo: int
    hi: int
    input: str
    output: str
    stop: bool
    force: bool
    left: Block | None = field(default=None, repr=False)
    right: Block | None = field(default=None, repr=False)
    deps: tuple[Dep, ...] = ()
    children: tuple[tuple[str, Cover], ...] = ()

    @property
    def size(self) -> int:
        return self.hi - self.lo

    @property
    def leaf(self) -> bool:
        return self.left is None


def leaf(
    seed: str,
    index: int,
    input: str,
    output: str,
    *,
    stop: bool = False,
    force: bool = False,
    deps: Sequence[Dep] = (),
    children: Sequence[tuple[str, Cover]] = (),
) -> Block:
    """The leaf of transition `index`, from state `input` to state `output`. Its dependencies are sorted by
    key, and a key may appear once. It is forced when `force` is set or a block of a nested loop is."""
    ordered = tuple(sorted(deps, key=lambda d: d.key))
    keys = [d.key for d in ordered]
    if len(set(keys)) != len(keys):
        raise ValueError(f"a dependency appears twice in leaf {index}")
    nested = tuple((path, tuple(cover)) for path, cover in children)
    force = force or any(b.force for _, cover in nested for b in cover)
    header = [
        "leaf",
        seed,
        index,
        Ref(input),
        Ref(output),
        stop,
        force,
        [d.wire() for d in ordered],
        [[path, [Ref(b.bid) for b in cover]] for path, cover in nested],
    ]
    return Block(
        digest("replay-block", header), seed, index, index + 1, input, output, stop, force, None, None, ordered, nested
    )


def joinable(left: Block, right: Block) -> bool:
    return (
        left.seed == right.seed
        and left.hi == right.lo
        and left.size == right.size
        and left.lo % (2 * left.size) == 0
        and left.output == right.input
        and not left.stop
    )


def join(left: Block, right: Block) -> Block:
    if not joinable(left, right):
        raise ValueError(f"blocks [{left.lo},{left.hi}) and [{right.lo},{right.hi}) cannot be joined")
    force = left.force or right.force
    header = ["node", left.seed, left.lo, right.hi, Ref(left.bid), Ref(right.bid), right.stop, force]
    return Block(
        digest("replay-block", header),
        left.seed,
        left.lo,
        right.hi,
        left.input,
        right.output,
        right.stop,
        force,
        left,
        right,
    )


def append(cover: Cover, block: Block) -> Cover:
    """`cover` followed by `block`, joining equal-size rightmost blocks as in binary addition. `block` may be
    a leaf or a reused aligned subtree, whose children are shared. `cover` must be a used prefix that
    `block` continues: same seed, adjacent, the state `cover` leaves is the state `block` enters, and
    `cover` has not stopped. A cover built from 0 by appending is maximal: no two adjacent blocks of it
    can be joined."""
    if not cover:
        if block.lo != 0:
            raise ValueError(f"a used prefix starts at 0, not {block.lo}")
    else:
        last = cover[-1]
        if last.seed != block.seed or last.hi != block.lo or last.output != block.input or last.stop:
            raise ValueError(f"block [{block.lo},{block.hi}) does not continue the cover ending at {last.hi}")
    out = [*cover, block]
    while len(out) >= 2 and joinable(out[-2], out[-1]):
        right = out.pop()
        out[-1] = join(out[-1], right)
    return tuple(out)


def split(cover: Cover, at: int) -> tuple[Cover, Cover]:
    """The blocks of `cover` before `at` and from `at` on. Descends only the block that straddles `at`.
    Splitting a maximal cover leaves nothing to coalesce: the two children of a split block land on
    opposite sides of `at`, or one of them is split again."""
    before: list[Block] = []
    after: list[Block] = []

    def place(b: Block) -> None:
        if b.hi <= at:
            before.append(b)
        elif b.lo >= at:
            after.append(b)
        elif b.left is not None and b.right is not None:
            place(b.left)
            place(b.right)
        else:
            raise AssertionError("a leaf cannot straddle a boundary")

    for b in cover:
        place(b)
    return tuple(before), tuple(after)


def leaves(cover: Cover) -> Iterator[Block]:
    """Every leaf of `cover`, in order."""
    stack = list(reversed(cover))
    while stack:
        b = stack.pop()
        if b.left is not None and b.right is not None:
            stack.append(b.right)
            stack.append(b.left)
        else:
            yield b


def blocks(cover: Cover) -> Iterator[Block]:
    """Every block of `cover` and below it, each once, including the covers of nested loops."""
    seen: set[str] = set()
    stack = list(cover)
    while stack:
        b = stack.pop()
        if b.bid in seen:
            continue
        seen.add(b.bid)
        yield b
        if b.left is not None and b.right is not None:
            stack += [b.left, b.right]
        for _, nested in b.children:
            stack += nested
