"""What one round of a body reads and declares."""

from __future__ import annotations

# A key the snapshot knows has no value: a row that does not exist, a call not yet answered.
ABSENT = object()
# What Ctx._await_key returns when the awaited key's timeout passed first.
TIMED_OUT = object()
