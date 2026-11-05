"""Every example's demo runs and its assertions hold."""

import asyncio
import importlib

import psycopg
import pytest

from examples.harness import MZ_URL


@pytest.fixture(autouse=True, scope="module")
def materialize() -> None:
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")


@pytest.mark.parametrize("example", ["refunds", "rebooking", "assistant"])
def test_demo(example: str) -> None:
    demo = importlib.import_module(f"examples.{example}.demo")
    asyncio.run(demo.run(quiet=True))
