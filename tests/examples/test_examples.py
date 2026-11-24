"""Every example's demo runs and its assertions hold, with time passing ten times faster."""

import asyncio
import importlib
from pathlib import Path

import pytest

import examples

pytestmark = pytest.mark.usefixtures("mz")


EXAMPLES = sorted(p.parent.name for p in Path(examples.__file__).parent.glob("*/demo.py"))


@pytest.mark.parametrize("example", EXAMPLES)
def test_demo(example: str) -> None:
    demo = importlib.import_module(f"examples.{example}.demo")
    asyncio.run(demo.run(quiet=True, time_scale=10))
