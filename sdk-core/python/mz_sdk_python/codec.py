"""Turn Python values into the JSON that the core and other workers read."""

from typing import Any

from pydantic import TypeAdapter

from mz_workflows_contracts import values


def encode(schema: TypeAdapter[Any], value: Any) -> str:
    """The canonical JSON of a value. It rejects a value that would read back as a different one."""
    typed = schema.validate_python(value, strict=True)
    text = values.dumps(schema.dump_python(typed, mode="json", warnings="error"))
    if schema.dump_python(schema.validate_json(text, strict=True)) != schema.dump_python(typed):
        raise ValueError("value does not round-trip through its declared type")
    return text
