"""Check a single transition grant against its registered state and input schemas."""

from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import Function, encode
from mz_workflows.sdk.spans import Span


def check_question(fn: Function, span: Span) -> None:
    spec = fn.loops.get(span.transition)
    if fn.name != span.base or not spec:
        raise ProtocolError("unauthorized transition")
    for schema, raw in ((spec.state, span.state), (spec.state, span.initial), (spec.inputs, span.inputs)):
        if encode(schema, schema.validate_json(raw, strict=True)) != raw:
            raise ProtocolError("noncanonical transition input")
