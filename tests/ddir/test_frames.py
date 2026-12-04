"""Binary frames: every input shape of the engine program round-trips, and a live server reads a fed frame
back through a binary tail as the same flat rows."""

from __future__ import annotations

import asyncio
import random
import struct
from collections.abc import Iterable
from typing import Any

import pytest

from mz_workflows.ddir import frames
from mz_workflows.ddir.codec import Names
from mz_workflows.ddir.engine import program
from mz_workflows.ddir.server import Connection, DdirServer, server_binary


def _value(shape: frames.Shape, rnd: random.Random) -> Any:
    if shape == frames.INT:
        return rnd.choice([0, 1, 200, -5, 2**61 + 7, rnd.randrange(-(2**62), 2**62)])
    if shape == frames.UNIT:
        return ()
    if shape[0] == "prod":
        return tuple(_value(f, rnd) for f in shape[1])
    return [_value(shape[1], rnd) for _ in range(rnd.randrange(4))]


def _flat(value: int | Iterable[Any]) -> tuple:
    if isinstance(value, int):
        return (value,)
    return tuple(x for v in value for x in _flat(v))


def test_every_engine_input_shape_round_trips() -> None:
    rnd = random.Random(7)
    shapes = frames.input_shapes(program(Names()))
    assert len(shapes) > 20 and "reads" in shapes
    for name, shape in shapes.items():
        keys = [_value(shape[0], rnd) for _ in range(50)]
        vals = [_value(shape[1], rnd) for _ in range(50)]
        diffs = [rnd.choice([1, -1, 3]) for _ in range(50)]
        rows = frames.decode(frames.encode(shape, keys, vals, diffs))
        assert rows == [(_flat(k), _flat(v), 0, d) for k, v, d in zip(keys, vals, diffs, strict=True)], name


def test_a_lone_integer_is_a_one_field_product() -> None:
    shape = frames.input_shapes('let w = input "w" : ((int), (int));')["w"]
    assert frames.decode(frames.encode(shape, [5], [9], [1])) == [((5,), (9,), 0, 1)]


def test_byte_leaves_and_list_strides_decode() -> None:
    # The server may store small integers a byte each, and a list of equal lengths by its stride.
    leaf = struct.pack("<3Q", 0, 8, 3) + bytes([1, 2, 255]) + bytes(5)
    listed = struct.pack("<5Q", 3, 1, 2, 3, 0) + struct.pack("<2Q", 64, 6) + struct.pack("<6q", *range(6))
    frame = struct.pack("<2Q", 3, 1) + leaf + listed + struct.pack("<3q", 1, 1, -1) + struct.pack("<3Q", 4, 4, 5)
    assert frames.decode(frame) == [((1,), (0, 1), 4, 1), ((2,), (2, 3), 4, 1), ((255,), (4, 5), 5, -1)]


@pytest.mark.skipif(server_binary() is None, reason="set $MZ_WORKFLOWS_DDIR_SERVER")
def test_a_fed_frame_comes_back_through_a_binary_tail() -> None:
    text = """
    let a = input "a" : ((int, int), (int, List(int)));
    let b = input "b" : ((int), ());
    output "a_out" = a;
    output "b_out" = b;
    """
    shapes = frames.input_shapes(text)
    a_keys, a_vals = [(1, -2), (3, 4)], [(5, [6, 7]), (8, [])]

    async def run() -> list:
        server = DdirServer()
        try:
            conn = await Connection.open(server.port)
            await conn.command("load p begin", text.split("\n"), "p end-load")
            seen: list = []
            for out in ("a_out", "b_out"):
                await conn.tail(
                    f"p::{out}",
                    lambda kind, payload, out=out: (
                        seen.extend((out, *r) for r in frames.decode(payload)) if kind == "data" else None
                    ),
                )
            for name, keys, vals in (("a", a_keys, a_vals), ("b", [9], [()])):
                payload = frames.encode(shapes[name], keys, vals, [1] * len(keys))
                await conn.command(f"feed p {name} time=3 frame {len(payload)}", payload=payload)
            await conn.command("open", ["seal p a 4", "seal p b 4", "spin"], "shut")
            await conn.close()
            return seen
        finally:
            server.stop()

    seen = asyncio.run(run())
    assert sorted(seen) == [
        ("a_out", (1, -2), (5, 6, 7), 3, 1),
        ("a_out", (3, 4), (8,), 3, 1),
        ("b_out", (9,), (), 3, 1),
    ]
