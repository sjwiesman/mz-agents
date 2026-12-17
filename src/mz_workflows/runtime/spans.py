"""Verify range proofs using only fresh traces and handles issued at this pin."""

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import Function, encode
from mz_workflows.sdk.spans import SPAN, Boundary, Span, scope


def check_question(fn: Function, span: Span) -> None:
    spec = fn.loops.get(span.transition)
    if fn.name != span.base or not spec:
        raise ProtocolError("unauthorized transition")
    for schema, raw in ((spec.state, span.state), (spec.state, span.initial), (spec.inputs, span.inputs)):
        if encode(schema, schema.validate_json(raw, strict=True)) != raw:
            raise ProtocolError("noncanonical transition input")


def check_answer(fn: Function, span: Span, raw: str) -> Boundary:
    answer = Boundary.decode(raw)
    schema = fn.loops[span.transition].state
    if not (span.lo < answer.end <= span.lo + span.width and (answer.stopped or answer.end == span.lo + span.width)):
        raise ProtocolError("wrong span end")
    if encode(schema, schema.validate_json(answer.state, strict=True)) != answer.state:
        raise ProtocolError("noncanonical transition result")
    return answer


type Ranges = dict[str, tuple[Span, Boundary | None]]


def check_edges(
    trace: pb.Trace, fn: Function, children: dict[int, str], ranges: Ranges, parent: Span | None
) -> Boundary | None:
    if trace.gap:
        if not parent or trace != pb.Trace(fn=SPAN, args=trace.args, gap=True):
            raise ProtocolError("invalid gap")
        return None
    if parent and parent.width > 1:
        # Structural answers have exactly the children implied by the
        # left boundary. They carry no code, witnesses or declarations.
        if len(children) != len(trace.slots) or len(children) not in (1, 2):
            raise ProtocolError("invalid span arity")
        left, answer = ranges.get(children[0], (None, None))
        if left != parent.half():
            raise ProtocolError("wrong left span")
        if answer and not answer.stopped:
            right, result = ranges.get(children.get(1, ""), (None, None))
            if right != parent.half(answer):
                raise ProtocolError("disconnected right span")
            answer = result
        elif len(children) != 1:
            raise ProtocolError("continued past stop or suspension")
        expected = pb.Trace(fn=SPAN, args=trace.args, slots=trace.slots, result=answer.encode() if answer else None)
        if trace != expected:
            raise ProtocolError("invalid composed result")
        return answer

    # An executable caller can own several named forests. Runs of ranges
    # must start at zero and abut exactly, including the incoming state.
    path, depth = parent.scope() if parent else scope(trace.fn, trace.args, fn.driver is not None)
    next_span = None
    names = set()
    for pos in range(len(trace.slots)):
        edge = ranges.get(children.get(pos, ""))
        if edge is None:
            if next_span:
                raise ProtocolError("unfinished loop")
            continue
        span, result = edge
        if next_span:
            if span != next_span:
                raise ProtocolError("disconnected loop")
        else:
            if (
                span.base != fn.name
                or span.path != path
                or span.depth != depth
                or span.lo != 0
                or span.width != 1
                or span.state != span.initial
                or span.name in names
            ):
                raise ProtocolError("wrong loop scope or initial state")
            names.add(span.name)
        next_span = span.following(result) if result and not result.stopped else None
    if next_span:
        raise ProtocolError("missing loop continuation")
    return check_answer(fn, parent, trace.result) if parent and trace.HasField("result") else None
