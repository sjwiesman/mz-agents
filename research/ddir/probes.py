"""Exercise alternative operators without changing the installed runtime."""

import math
from pathlib import Path
from statistics import median

from mz_workflows.ddir.engine import program
from mz_workflows.ddir.server import ROOT as DDIR_ROOT

ROOT = Path(__file__).parent


GENERAL = (DDIR_ROOT / "types.ddp").read_text() + (ROOT / "general.ddp").read_text()


def recursive(slots: int):
    """Run the installed graph with a repeated-minimum matcher for comparison."""
    before, match = program(slots).split("let jobs = line")
    _, after = match.split("set queued =")
    return before + (ROOT / "recursive.ddp").read_text() + "set queued =" + after


GUARDS = (
    (DDIR_ROOT / "types.ddp").read_text() + (ROOT / "guards.ddp").read_text() + (DDIR_ROOT / "resolver.ddp").read_text()
)
GUARD_INPUTS = ("checks", "edits", "replies")


def summary(samples):
    return round(median(samples), 2), round(sorted(samples)[math.ceil(0.95 * len(samples)) - 1], 2)
