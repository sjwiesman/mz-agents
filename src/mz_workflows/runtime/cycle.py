"""Validate permanent decisions and their business identities."""

import json

from mz_workflows import FinalPage, Function
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import Proof
from mz_workflows.sdk.app import encode


def finalize(fn: Function, args: str, root: Proof) -> list[str]:
    """Validate the pinned order and return one encoded result per position."""
    assert fn.final and root.result is not None
    if isinstance(fn.final, FinalPage):
        assert fn.element and args
        page = json.loads(args).get(fn.final.items)
        if not isinstance(page, list) or not 1 <= len(page) <= fn.final.limit:
            raise ProtocolError("expected a nonempty bounded final page")
        keys = [item.get(fn.final.key) if isinstance(item, dict) else None for item in page]
        if any(not isinstance(k, str) or not k for k in keys) or len(set(keys)) != len(keys):
            raise ProtocolError("expected distinct nonempty text identities")
        # The typed page must preserve the order of the pinned JSON records.
        (driver,) = fn.arguments(args)
        if keys != [getattr(item, fn.final.key) for item in getattr(driver, fn.final.items)]:
            raise ProtocolError("driver changed final identities")
        results = fn.result.validate_json(root.result, strict=True)
        if len(results) != len(keys):
            raise ProtocolError("expected one final value per input")
        values = [encode(fn.element, result) for result in results]
    else:
        values = [root.result]

    if any(blocked for _, _, _, _, blocked in root.reads):
        raise ProtocolError("blocked final input")
    return values
