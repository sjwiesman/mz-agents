"""Validate permanent decisions and their business identities."""

import json
from uuid import uuid4

from mz_workflows import FinalPage, Function
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime import graph
from mz_workflows.runtime.evidence import FinalProof, Proof
from mz_workflows.runtime.prefix import Proposal
from mz_workflows.sdk.app import encode


def finalize(fn: Function, job: graph.Work, root: Proof, pin: int) -> Proposal:
    """Bind a complete return to the runtime's driver identities in one blind ticket."""
    assert fn.final and root.result is not None
    if isinstance(fn.final, FinalPage):
        assert fn.element and job.args
        page = json.loads(job.args).get(fn.final.items)
        if not isinstance(page, list) or not 1 <= len(page) <= fn.final.limit:
            raise ProtocolError("expected a nonempty bounded final page")
        keys = [item.get(fn.final.key) if isinstance(item, dict) else None for item in page]
        if any(not isinstance(k, str) or not k for k in keys) or len(set(keys)) != len(keys):
            raise ProtocolError("expected distinct nonempty text identities")
        # The typed page must preserve the order of the pinned JSON records.
        (driver,) = fn.arguments(job.args)
        if keys != [getattr(item, fn.final.key) for item in getattr(driver, fn.final.items)]:
            raise ProtocolError("driver changed final identities")
        results = fn.result.validate_json(root.result, strict=True)
        if len(results) != len(keys):
            raise ProtocolError("expected one final value per input")
        values = [encode(fn.element, result) for result in results]
    else:
        keys, values = [job.key], [root.result]

    if any(blocked for _, _, _, _, blocked in root.reads):
        raise ProtocolError("blocked final input")
    condition = {}
    if isinstance(root, FinalProof) and (pending := root.pending) is not None:
        condition = dict(
            status="pending",
            request=job.args,
            source=pending.source,
            accept=pending.accept,
            release=dict(pending.release),
        )
    writes = {
        ("final", f"{fn.name}:{key}"): json.dumps(
            dict(workflow=fn.name, owner=job.owner, key=key, encoded=value, **condition), separators=(",", ":")
        )
        for key, value in zip(keys, values, strict=True)
    }
    return Proposal(uuid4().hex, pin, writes, bind=frozenset(writes))
