"""Read the fixed expectations shared by the runtime, core and SDK tests."""

import json
from pathlib import Path
from typing import Any


def fixture(name: str) -> Any:
    return json.loads(Path(__file__).with_name(f"{name}.json").read_text(encoding="utf-8"))
