"""Static DDP sources shared by the runtime and its test programs."""

from pathlib import Path

DDP_ROOT = Path(__file__).with_name("ddp")
DEFINITIONS = (
    "types",
    "functions/decide",
    "functions/rules",
    "functions/facts",
    "functions/line",
    "functions/spread",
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


# The scheduler outputs of dispatch.ddp. The engine needs them for the mirror. Some have rows in one cut only, so a
# table would be empty again at once. durable.ddp keeps what SQL should see, and gives the others their columns.
SCHEDULER = {
    **{name: name for name in ("history", "releases", "evaluation_starts", "service_starts", "lease_starts")},
    "evaluation_ends": "evaluation_ends",
    "evaluation_queue": "queued_evaluations",
    "service_queue": "queued_services",
    "isolation": "isolated",
}


def durable() -> str:
    """The program for a DDIR runtime of Materialize, which outlives the engine. sources.py adds the inputs."""
    text = source(*DEFINITIONS, *(f"program/{part}" for part in PARTS))
    for name, private in SCHEDULER.items():
        old, new = f"\noutput {name} =", f"\nlet {private} ="
        if text.count(old) != 1:
            raise ValueError(f"expected one output {name}")
        text = text.replace(old, new)
    return f"{text}\n{source('program/durable')}"
