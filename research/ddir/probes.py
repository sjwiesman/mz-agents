"""Exercise alternative operators without changing the installed runtime."""

import math
from pathlib import Path
from statistics import median

from mz_workflows.runtime.programs import source
from research.ddir.direct import program

ROOT = Path(__file__).parent


GENERAL = source("types") + (ROOT / "general.ddp").read_text()


def recursive(slots: int):
    """Run the installed graph with a repeated-minimum matcher for comparison."""
    before, match = program(slots).split("let jobs = line")
    _, after = match.split("set queued =")
    return before + (ROOT / "recursive.ddp").read_text() + "set queued =" + after


GUARDS = source("types") + (ROOT / "guards.ddp").read_text() + source("program/resolver")
GUARD_INPUTS = ("checks", "edits", "replies", "running")


def summary(samples):
    return round(median(samples), 2), round(sorted(samples)[math.ceil(0.95 * len(samples)) - 1], 2)
