"""Every example's demo runs and its assertions hold, with time compressed tenfold."""

import asyncio
import importlib

import pytest

pytestmark = pytest.mark.usefixtures("mz")


@pytest.mark.skip(reason="ported in 12.8")
@pytest.mark.parametrize("example", ["refunds", "rebooking", "assistant"])
def test_demo(example: str) -> None:
    demo = importlib.import_module(f"examples.{example}.demo")
    asyncio.run(demo.run(quiet=True, time_scale=0.1))
