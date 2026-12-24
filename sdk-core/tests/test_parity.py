"""Give the native and the Wasm build of the core the same bytes, and compare all that they answer.

The artifact, the frames and their order come from tests/protocol/traces.py. The operations of the host
between those frames are written out in `job`. Node runs the Wasm build without any imports.

This checks the schema, the artifact and the script of operations, and needs no build of the core:

    uv run --locked pytest -q sdk-core/tests/test_parity.py -k fixtures

The whole file needs Node and both builds:

    cargo build --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi
    cargo build --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi --target wasm32-unknown-unknown
    uv run --locked pytest -q sdk-core/tests/test_parity.py
"""

from importlib import import_module
from typing import Any

import pytest
from conftest import Native, Wasm

from mz_workflows_contracts import application_id, decode_application, encode_application, schema_pb2 as schema
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.conformance.test_registration import application as generated
from tests.contracts.test_contracts import invalid_applications
from tests.contracts.vectors import application
from tests.protocol.traces import app, traces

# The name of one field of a oneof, and the fields of its message. A token is a name until `Session` resolves it.
type Choice = tuple[str, Any]
# An operation of the host, the frames that the core then sends, and its transfer.
type Step = tuple[Choice, list[pb.Frame], Choice]

IDLE: Choice = ("idle", {})
AWAIT: Choice = ("await_reply", {})
CANCEL: Choice = ("abort", {"reason": "REASON_CANCELLED"})
CANCELLED: Choice = ("closed", {"code": "CODE_CANCELLED"})


class Session:
    """A session on every engine. Each one gets the same bytes and has to give the expected output.

    Without engines, the expected output stands in for theirs, which checks the script of operations.
    """

    def __init__(self, host: Any, engines: list[Native | Wasm], artifact: bytes, frames: list[pb.Frame], then: Choice):
        self.host, self.engines, self.tokens = host, engines, {}
        opened = [engine.open(artifact) for engine in engines]
        self.handles = [handle for handle, _ in opened]
        assert all((handle == 0) == (then[0] == "closed") for handle in self.handles)
        self._check([raw for _, raw in opened], frames, then)

    def run(self, steps: list[Step]) -> None:
        for operation, frames, then in steps:
            self.step(self._message(self.host.Input, operation).SerializeToString(), frames, then)

    def step(self, data: bytes, frames: list[pb.Frame], then: Choice) -> None:
        pairs = zip(self.engines, self.handles, strict=True)
        self._check([engine.step(handle, data) for engine, handle in pairs], frames, then)

    def close(self) -> None:
        for engine, handle in zip(self.engines, self.handles, strict=True):
            engine.close(handle)

    def _message(self, kind: Any, choice: Choice) -> Any:
        name, fields = choice
        if isinstance(fields, dict) and "token" in fields:
            fields = {**fields, "token": self.tokens.get(fields["token"], fields["token"])}
        return kind(**{name: fields})

    def _check(self, raw: list[bytes], frames: list[pb.Frame], then: Choice) -> None:
        name, fields = then
        outputs = [self.host.Output.FromString(data) for data in raw]
        if name == "run":
            token = outputs[0].run.token if outputs else len(self.tokens) + 1
            assert token > 0 and token not in self.tokens.values()
            self.tokens[fields["token"]] = token
        expected = self._message(self.host.Output, then)
        # Equal frames can differ in the bytes of a map, so compare them as messages.
        sent = [[pb.Frame.FromString(frame) for frame in output.frames] for output in outputs]
        for output in outputs:
            output.ClearField("frames")
        assert all(output == outputs[0] for output in outputs)
        assert all(each == frames for each in sent)
        for output in outputs:
            if name in ("rejected", "closed"):
                getattr(output, name).ClearField("message")
            assert output == expected


def job(epoch: int, *, blocked: bool = False) -> tuple[pb.Frame, list[Step]]:
    """The hello frame, and every step of the assignment at this epoch, with the operations of both callbacks."""
    trace = traces()["nested call and repeat"]
    for _, frame in trace[1:]:
        frame.assignment.epoch = epoch
    invoke, found, values = (frame for side, frame in trace if side == "runtime")
    hello, lookup, fetch, batch, finish = (frame for side, frame in trace if side == "worker")
    total, price = f"total at {epoch}", f"price at {epoch}"
    ask = ("call", {"token": total, "fn": "price", "args": '["West"]'})
    steps: list[Step] = [
        (receive(invoke), [], ("run", {"token": total, "fn": "total", "args": invoke.invoke.args})),
        (ask, [lookup], AWAIT),
        (receive(found), [], ("run", {"token": price, "fn": "price", "args": '["West"]'})),
        # The caller is suspended.
        (complete(total, "0"), [], inactive(total)),
        (("read", {"token": price, "source": "app.rates", "key": "West"}), [fetch], AWAIT),
    ]
    if blocked:
        # Neither a caught unwind nor a return from cleanup may turn a blocked read into a result.
        values.values.CopyFrom(pb.Values(read_id=1, blocked=True))
        batch.batch.ClearField("facts")
        for _ in range(2):
            batch.batch.facts.add().end.suspended = True
        finish.finish.count = 4
        return hello, [
            *steps,
            (receive(values), [], ("unwind", {"token": price})),
            (complete(price, "4"), [], ("rejected", {"token": price, "code": "CODE_STOPPED"})),
            (("unwound", {"token": price}), [], ("unwind", {"token": total})),
            (("unwound", {"token": total}), [batch, finish], IDLE),
        ]
    return hello, [
        *steps,
        (receive(values), [], ("resume", {"token": price, "value": values.values.payload})),
        (complete(price, "4"), [], ("resume", {"token": total, "value": "4"})),
        # The child has ended.
        (complete(price, "4"), [], inactive(price)),
        (ask, [], ("resume", {"token": total, "value": "4"})),
        (complete(total, "8"), [batch, finish], IDLE),
    ]


def receive(frame: pb.Frame) -> Choice:
    return "frame", frame.SerializeToString()


def complete(token: str, result: str) -> Choice:
    return "complete", {"token": token, "result": result}


def inactive(token: str) -> Choice:
    return "rejected", {"token": token, "code": "CODE_INACTIVE_TOKEN"}


def check(host: Any, engines: list[Native | Wasm]) -> None:
    artifact = app.build_artifact()
    hello, steps = job(10)
    start, *rest = job(11)[1]
    # A session serves one job after another, and a token of the first is never valid in the second.
    steps = [*steps, start, (complete("total at 10", "8"), [], inactive("total at 10")), *rest]

    def cancel_everywhere() -> None:
        for count in range(1, len(steps) + 1):
            session = Session(host, engines, artifact, [hello], IDLE)
            session.run(steps[:count])
            session.run([(CANCEL, [], CANCELLED), (complete("total at 10", "8"), [], CANCELLED)])
            session.close()

    Session(host, engines, b"\xff", [], ("closed", {"code": "CODE_INVALID_ARTIFACT"}))
    kept = Session(host, engines, artifact, [hello], IDLE)
    kept.step(b"", [], ("rejected", {"code": "CODE_INVALID_INPUT"}))
    kept.run(steps[:5])
    # Other sessions come and go while this one waits for a reply.
    cancel_everywhere()
    kept.run(steps[5:])
    kept.run(job(12, blocked=True)[1])
    kept.run(job(13)[1])
    kept.close()

    # Wasm memory never shrinks, so a session or an output that leaks shows as growth.
    for wasm in (engine for engine in engines if isinstance(engine, Wasm)):
        before = wasm.ask("memory")
        for _ in range(30):
            cancel_everywhere()
        assert wasm.ask("memory") == before


def test_the_fixtures_are_consistent(host):
    check(host, [])


def test_native_and_wasm_give_the_same_outputs(host, engines):
    check(host, engines)


def build(host, engines, declarations: bytes):
    native, wasm = (engine.build(declarations) for engine in engines)
    assert wasm == native
    result = host.BuildResult.FromString(native)
    if result.error:
        assert not result.artifact and not result.fingerprint
    else:
        assert result.fingerprint == application_id(result.artifact)
        assert encode_application(decode_application(result.artifact)) == result.artifact
    return result


def test_registration(host, engines):
    original = encode_application(application())
    for raw in [original, app.build_artifact(), generated().build_artifact()]:
        result = build(host, engines, raw)
        assert not result.error, result.error
        assert build(host, engines, result.artifact) == result
        shuffled = decode_application(raw)
        shuffled.functions.reverse()
        shuffled.views.reverse()
        assert build(host, engines, shuffled.SerializeToString()) == result
    for bad in [b"", original[:-1], original + b"\xfa\x01\x00", original + b"\x08\x01"]:
        assert build(host, engines, bad).error


def test_expand_a_loop_in_both_targets(host, engines):
    expansion = import_module("mz_workflows_host.expansion_pb2")
    integer = schema.Schema(root=schema.Type(integer=schema.Integer()))
    request = expansion.Expansion(application=application())
    request.loops.add(name="walk", state=integer, inputs=integer)
    raw = request.SerializeToString()
    native, wasm = (engine.expand(raw) for engine in engines)
    assert native == wasm
    result = host.BuildResult.FromString(native)
    assert not result.error, result.error
    artifact = decode_application(result.artifact)
    assert {"walk", "walk$range"} <= {fn.name for fn in artifact.functions}
    assert result == build(host, engines, result.artifact)


@pytest.mark.parametrize(("edit", "error"), invalid_applications())
def test_registration_mistakes(host, engines, edit, error):
    declarations = application()
    edit(declarations)
    result = build(host, engines, declarations.SerializeToString())
    if error == "canonical":
        # Only the builder may normalize settings. An installed artifact must already be canonical.
        assert not result.error
        built = decode_application(result.artifact)
        assert next(fn.settings for fn in built.functions if fn.name == "quote") == '{"a":2,"b":1}'
    else:
        assert result.error, error


def test_numbers_and_unicode_in_settings(host, engines):
    """Check binary64 spellings throughout the exponent range, including subnormal values."""
    import json
    import math
    import random
    import struct

    from mz_workflows_contracts import dumps

    random_bytes = random.Random(8324).randbytes
    numbers = [struct.unpack(">d", random_bytes(8))[0] for _ in range(4096)]
    values = {"😀": [-0.0, 5e-324, 1e-5, 1e16], "\ue000": [v for v in numbers if math.isfinite(v)]}
    declarations = application()
    quote = next(fn for fn in declarations.functions if fn.name == "quote")
    quote.settings = json.dumps(values)
    result = build(host, engines, declarations.SerializeToString())
    assert not result.error, result.error
    normalized = decode_application(result.artifact)
    assert next(fn.settings for fn in normalized.functions if fn.name == "quote") == dumps(values)


def test_repeated_session_lifetimes(host, engines):
    """Replay the same calls after warmup. Vary where an open job is cancelled."""
    import os

    cycles = int(os.environ.get("MZ_SDK_CYCLES", "32"))
    assert cycles > 0
    hello, steps = job(10)
    artifact = app.build_artifact()
    wasm = next(engine for engine in engines if isinstance(engine, Wasm))

    def run(count: int) -> None:
        session = Session(host, engines, artifact, [hello], IDLE)
        try:
            session.run(steps[:count])
            if count < len(steps):
                session.run([(CANCEL, [], CANCELLED)])
        finally:
            session.close()

    for count in range(len(steps) + 1):
        run(count)
    before = wasm.ask("memory")
    for i in range(cycles):
        run(i % (len(steps) + 1))
    assert wasm.ask("memory") == before
