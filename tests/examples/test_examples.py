"""Every example's demo runs and its assertions hold, with time passing ten times faster. A demo
whose story is a race between short durations names a gentler `TEST_TIME_SCALE`. The agent demos ask
a real model, so they run only when `MZ_WORKFLOWS_MODEL` names one."""

import asyncio
import importlib
import os
from pathlib import Path

import pytest

import examples

pytestmark = pytest.mark.usefixtures("mz")


ROOT = Path(examples.__file__).parent
EXAMPLES = sorted(p.parent.relative_to(ROOT).as_posix() for p in ROOT.glob("*/*/demo.py"))


@pytest.mark.parametrize("example", EXAMPLES)
def test_demo(example: str) -> None:
    if example.startswith("agents/") and not os.environ.get("MZ_WORKFLOWS_MODEL"):
        pytest.skip("an agent demo asks a real model: set MZ_WORKFLOWS_MODEL and the provider's API key")
    demo = importlib.import_module(f"examples.{example.replace('/', '.')}.demo")
    asyncio.run(demo.run(quiet=True, time_scale=getattr(demo, "TEST_TIME_SCALE", 10)))
