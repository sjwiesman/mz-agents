"""IDs of wire values and engine keys, for an implementation in another language to reproduce.

Each ID is the SHA-256 of the canonical JSON of `["mz-workflows-1", namespace, value]`.
"""

import json
from pathlib import Path
from typing import Any

from mz_workflows_contracts import digest, dumps

OUT = Path(__file__).with_name("vectors.json")

CASES: list[tuple[str, Any]] = [
    ("test", None),
    ("other", None),
    ("test", False),
    ("test", True),
    ("test", 1),
    ("test", 1.0),
    ("test", "1"),
    # A decimal is text on the wire, so its spelling counts.
    ("test", "1.0"),
    ("test", "1.00"),
    ("test", [True, 1]),
    ("test", {"b": 1, "a": None}),
    ("test", {"b": 1}),
    # The action and the key of its target.
    ("resource", ["purchase", "o/a~1b"]),
    ("resource", ["purchase", "o/a/b"]),
    ("resource", ["charge", "o"]),
    # The build, owner, observable, version and canonical text of the arguments.
    ("observe", ["shop-1", "fulfill:o", "model", "scripted-1", '["1.0"]']),
    ("observe", ["shop-1", "fulfill:o", "model", "scripted-1", '["1.00"]']),
    ("observe", ["shop-1", "fulfill:p", "model", "scripted-1", '["1.0"]']),
]


def vectors() -> str:
    cases = [{"namespace": name, "value": dumps(value), "id": digest(name, value)} for name, value in CASES]
    return json.dumps(cases, indent=2) + "\n"


if __name__ == "__main__":
    OUT.write_text(vectors())
