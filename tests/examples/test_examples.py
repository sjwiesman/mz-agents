"""Every example's demo runs and its assertions hold, with time passing ten times faster."""

import asyncio
import importlib

import pytest

pytestmark = pytest.mark.usefixtures("mz")


@pytest.mark.parametrize("example", ["refunds", "rebooking", "assistant"])
def test_demo(example: str) -> None:
    demo = importlib.import_module(f"examples.{example}.demo")
    asyncio.run(demo.run(quiet=True, time_scale=10))
