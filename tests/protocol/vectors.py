"""Typed identity fixtures independent of the Python worker."""

import json
from decimal import Decimal
from pathlib import Path

from mz_workflows_contracts.protocol.framed import ABSENT, digest

OUT = Path(__file__).with_name("vectors.json")


def vectors() -> str:
    values = {
        "absent": ABSENT,
        "null": None,
        "false": False,
        "true": True,
        "int": 1,
        "decimal": Decimal("1.00"),
        "string": "1",
        "tuple": [True, 1],
        "map": {"n": 1},
    }
    return json.dumps({name: digest("test", v) for name, v in values.items()}, indent=2) + "\n"


if __name__ == "__main__":
    OUT.write_text(vectors())
