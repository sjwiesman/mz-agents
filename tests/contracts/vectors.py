"""Encodings and IDs of the fixtures, for an implementation in another language to reproduce."""

import json
from pathlib import Path
from typing import Any

from google.protobuf.json_format import ParseDict

from mz_workflows_contracts import application_id, digest, encode_application, loads
from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_contracts.rules_pb2 import Rules

HERE = Path(__file__).parent
OUT = HERE / "vectors.json"


def fixture(name: str) -> Any:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"))


def application() -> Application:
    return ParseDict(fixture("application"), Application())


def vectors() -> str:
    raw = encode_application(application())
    values = {text: digest("test", loads(text)) for case in fixture("values").values() for text in case["valid"]}
    rules = {
        name: ParseDict(rules, Rules()).SerializeToString(deterministic=True).hex()
        for name, rules in fixture("rules")["valid"].items()
    }
    ids = {"application": {"bytes": raw.hex(), "id": application_id(raw)}, "values": values, "rules": rules}
    return json.dumps(ids, indent=2, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    OUT.write_text(vectors(), encoding="utf-8")
