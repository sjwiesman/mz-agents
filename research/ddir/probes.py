"""Exercise alternative operators without changing the installed runtime."""

import math
from pathlib import Path
from statistics import median

from mz_workflows.ddir.engine import PROGRAM
from mz_workflows.ddir.server import RESOLVER

ROOT = Path(__file__).parent


def ranked(slots: int, program: str = PROGRAM):
    """Substitute only the matching scope, leaving scheduling and pinning intact."""
    if slots < 1:
        raise ValueError("positive slot count required")
    before, scope = program.split("pair: {")
    _, after = scope.split("\n}", 1)
    matcher = (ROOT / "rank.ddp").read_text().replace("limit 32,", f"limit {slots},")
    return before + matcher + after.replace("pair::matched", "matched")


GUARDS = (ROOT / "guards.ddp").read_text()


def specialized():
    """Keep the graph and admission code. Only the resolver interface changes scope."""
    if not PROGRAM.startswith(RESOLVER):
        raise ValueError("expected the resolver at the start of the program")
    return GUARDS + PROGRAM.removeprefix(RESOLVER).replace("resolve::accepted", "accepted")


def summary(samples):
    return round(median(samples), 2), round(sorted(samples)[math.ceil(0.95 * len(samples)) - 1], 2)
