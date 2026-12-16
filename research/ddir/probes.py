"""Exercise alternative operators without changing the installed runtime."""

import math
from pathlib import Path
from statistics import median

from mz_workflows.ddir.engine import program
from mz_workflows.ddir.server import RESOLVER

ROOT = Path(__file__).parent


GENERAL = (ROOT / "general.ddp").read_text()


def recursive(slots: int):
    """Run the installed graph with a repeated-minimum matcher for comparison."""
    before, match = program(slots).split("let jobs = line")
    _, after = match.split("set queued =")
    return before + (ROOT / "recursive.ddp").read_text() + "set queued =" + after


# The isolated guard benchmark has three inputs. Keep their original
# shapes and make the channel numbers contiguous for the server.
GUARDS = RESOLVER.replace("input 29 ", "input 1 ").replace("input 14 ", "input 2 ")


def summary(samples):
    return round(median(samples), 2), round(sorted(samples)[math.ceil(0.95 * len(samples)) - 1], 2)
