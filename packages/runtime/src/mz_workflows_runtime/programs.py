"""Static DDP sources shared by the runtime and its test programs."""

from pathlib import Path

DDP_ROOT = Path(__file__).with_name("ddp")
# The planner prints an option as the first enum with the same payloads. The rules have optional text, and
# validation declares the enum with that shape. It comes first so that a printed program keeps its order.
DEFINITIONS = (
    "types",
    "functions/validation",
    "functions/decide",
    "functions/rules",
    "functions/facts",
    "functions/traversal",
)
PARTS = (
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
    "assignment",
    "delivery",
    "intake",
    "validation",
    "dispatch",
)


def source(*parts: str) -> str:
    """Join named files in declaration order, including the walkthroughs."""
    return "\n".join((DDP_ROOT / f"{part}.ddp").read_text(encoding="utf-8") for part in parts)
