"""Turn Python values into the JSON and the times that the core and other workers read."""

from datetime import UTC, datetime, timedelta
from typing import Any

from pydantic import TypeAdapter

from mz_workflows_contracts import values

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def encode(schema: TypeAdapter[Any], value: Any) -> str:
    """The canonical JSON of a value. It rejects a value that would read back as a different one."""
    typed = schema.validate_python(value, strict=True)
    text = values.dumps(schema.dump_python(typed, mode="json", warnings="error"))
    if schema.dump_python(schema.validate_json(text, strict=True)) != schema.dump_python(typed):
        raise ValueError("value does not round-trip through its declared type")
    return text


def to_epoch_ms(when: datetime) -> int:
    """Milliseconds since 1970, rounded up so that a deadline is never early."""
    if when.utcoffset() is None:
        raise ValueError("expected a time with a timezone")
    return -((EPOCH - when) // timedelta(milliseconds=1))


def from_epoch_ms(ms: int) -> datetime:
    return EPOCH + timedelta(milliseconds=ms)
