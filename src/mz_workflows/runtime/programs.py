"""Static DDP sources shared by the runtime and its test programs."""

from pathlib import Path

DDP_ROOT = Path(__file__).with_name("ddp")
DEFINITIONS = (
    "types",
    "functions/totals",
    "functions/decide",
    "functions/admission",
    "functions/competition",
    "functions/allocations",
    "functions/budgets",
    "functions/facts",
    "functions/traversal",
    "functions/validation",
)
PARTS = (
    "guards",
    "resolver",
    "inputs",
    "samples",
    "admission",
    "nodes",
    "receipts",
    "graph",
    "providers",
    "allocations",
    "budgets",
    "assignment",
    "delivery",
    "intake",
    "validation",
    "dispatch",
)


def source(*parts: str) -> str:
    """Join named files in declaration order, including the walkthroughs."""
    return "\n".join((DDP_ROOT / f"{part}.ddp").read_text(encoding="utf-8") for part in parts)
