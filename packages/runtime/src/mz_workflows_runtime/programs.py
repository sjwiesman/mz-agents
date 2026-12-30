"""Static DDP sources shared by the runtime and its test programs."""

from pathlib import Path

DDP_ROOT = Path(__file__).with_name("ddp")
DEFINITIONS = (
    "types",
    "functions/decide",
    "functions/rules",
    "functions/facts",
    "functions/line",
    "functions/traversal",
    "functions/validation",
)
PARTS = (
    "builds",
    "guards",
    "resolver",
    "inputs",
    "samples",
    "ledger",
    "admission",
    "nodes",
    "receipts",
    "graph",
    "providers",
    "allocations",
    "calls",
    "reasons",
    "doubts",
    "waiting",
    "blame",
    "assignment",
    "delivery",
    "intake",
    "failures",
    "validation",
    "dispatch",
)


def source(*parts: str) -> str:
    """Join named files in declaration order, including the walkthroughs."""
    return "\n".join((DDP_ROOT / f"{part}.ddp").read_text(encoding="utf-8") for part in parts)
