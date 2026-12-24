"""Run real callbacks on the native core, against a scripted runtime on a socket.

cargo has to build the extension first. The README of the host has the commands.
"""

import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager

import pytest
from mz_sdk_python import Context, RequestRejected, SessionClosed, View, Worker
from pydantic import BaseModel
from websockets.exceptions import ConnectionClosed, ConnectionClosedError
from websockets.sync.server import ServerConnection, serve

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.protocol.traces import app, traces

TRACE = traces()["nested call and repeat"]
INVOKE, FOUND, VALUES = (frame for side, frame in TRACE if side == "runtime")
EXPECTED = [frame for side, frame in TRACE if side == "worker"]
BLOCKED = pb.Frame(assignment=VALUES.assignment, values=pb.Values(read_id=1, blocked=True))
ARTIFACT = app.build_artifact()


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


rates = View("app.rates", Rate)


def read_price(ctx: Context, zone: str) -> int:
    rate = ctx.read(rates, zone)
    return rate.price if rate else 0


def bind(body: Callable, log: list[str], before: Callable[[Context], None] = lambda ctx: None) -> Worker:
    """Both callbacks. `total` logs its first answer, any exception that it can catch, and its cleanup."""
    worker = Worker()

    @worker.compute
    def price(ctx: Context, zone: str) -> int:
        return body(ctx, zone)

    @worker.workflow
    def total(ctx: Context, order: Order) -> int:
        before(ctx)
        try:
            first = ctx.call(price, order.zone)
            log.append(f"price {first}")
            return first + ctx.call(price, order.zone)
        except Exception as error:
            log.append(f"caught {error!r}")
            raise
        finally:
            log.append("total ends")

    return worker


@contextmanager
def runtime(*replies: pb.Frame, code: int = 1000) -> Generator[tuple[str, list[pb.Frame]]]:
    """Send the next reply whenever the worker waits for one, and close when there is none left.

    It yields the address and the frames of the worker, which are complete once the block ends.
    """
    sent: list[pb.Frame] = []
    done = threading.Event()

    def peer(socket: ServerConnection) -> None:
        def receive() -> pb.Frame:
            raw = socket.recv(timeout=10)
            assert isinstance(raw, bytes)
            sent.append(pb.Frame.FromString(raw))
            return sent[-1]

        try:
            receive()
            for reply in replies:
                socket.send(reply.SerializeToString())
                while not waits(receive()):
                    pass
            socket.close(code)
            while True:
                receive()
        except (ConnectionClosed, TimeoutError):
            pass
        finally:
            done.set()

    with serve(peer, "127.0.0.1", 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield f"ws://127.0.0.1:{server.socket.getsockname()[1]}/connect", sent
        assert done.wait(20)


def waits(frame: pb.Frame) -> bool:
    """Whether the worker waits after this frame, for an answer to the last fact or for the next job."""
    if frame.HasField("batch"):
        return bool(frame.batch.facts) and frame.batch.facts[-1].WhichOneof("site") in ("lookup", "fetch")
    return True


def test_a_nested_call_and_a_repeat_send_the_frames_of_the_trace():
    log: list[str] = []
    with runtime(INVOKE, FOUND, VALUES) as (url, sent):
        bind(read_price, log).serve(ARTIFACT, url)
    assert sent == EXPECTED
    assert log == ["price 4", "total ends"]


def test_a_rejected_request_leaves_the_callback_in_control():
    def before(ctx: Context) -> None:
        # Only price declares this view.
        with pytest.raises(RequestRejected, match="CODE_NOT_GRANTED"):
            ctx.read(rates, "West")

    with runtime(INVOKE, FOUND, VALUES) as (url, sent):
        bind(read_price, [], before).serve(ARTIFACT, url)
    assert sent == EXPECTED


def test_a_blocked_row_unwinds_the_job_and_the_next_one_starts_from_the_top():
    log: list[str] = []

    def price(ctx: Context, zone: str) -> int:
        try:
            return read_price(ctx, zone)
        except Exception:
            log.append("caught")
            raise
        finally:
            log.append("price ends")

    later = [pb.Frame.FromString(frame.SerializeToString()) for frame in (INVOKE, FOUND, VALUES)]
    for frame in later:
        frame.assignment.epoch = 11
    with runtime(INVOKE, FOUND, BLOCKED, *later) as (url, sent):
        bind(price, log).serve(ARTIFACT, url)
    assert log == ["price ends", "total ends", "price ends", "price 4", "total ends"]
    assert [frame.assignment.epoch for frame in sent if frame.HasField("finish")] == [10, 11]
    ends = [fact.end for frame in sent for fact in frame.batch.facts if fact.HasField("end")]
    assert [end.WhichOneof("outcome") for end in ends] == ["suspended", "suspended", "result", "result"]


def test_a_callback_cannot_turn_a_stop_into_a_result():
    log: list[str] = []

    def price(ctx: Context, zone: str) -> int:
        for _ in range(2):
            try:
                ctx.read(rates, zone)
            except BaseException as stop:  # noqa: BLE001
                log.append(type(stop).__name__)
        return 7

    with runtime(INVOKE, FOUND, BLOCKED) as (url, sent):
        bind(price, log).serve(ARTIFACT, url)
    assert log == ["_Stop", "_Stop", "total ends"]
    assert sent[-1].HasField("finish")


def test_a_failing_cleanup_does_not_replace_the_stop():
    def price(ctx: Context, zone: str) -> int:
        try:
            return read_price(ctx, zone)
        finally:
            raise ValueError("cleanup")

    with runtime(INVOKE, FOUND, BLOCKED) as (url, sent):
        bind(price, []).serve(ARTIFACT, url)
    assert sent[-1].HasField("finish")


def test_an_error_ends_the_session_and_its_details_stay_here():
    log: list[str] = []

    def price(ctx: Context, zone: str) -> int:
        raise ValueError("secret")

    with runtime(INVOKE, FOUND) as (url, sent), pytest.raises(ValueError, match="secret"):
        bind(price, log).serve(ARTIFACT, url)
    # The caller unwinds and cannot catch the error.
    assert log == ["total ends"]
    assert sent[-1].HasField("failure")
    assert "secret" not in str(sent) and "ValueError" not in str(sent)


def test_cleanup_after_the_end_cannot_ask_for_more():
    def price(ctx: Context, zone: str) -> int:
        try:
            return read_price(ctx, zone)
        finally:
            ctx.read(rates, "East")

    # The runtime closes while price waits for its row.
    with runtime(INVOKE, FOUND) as (url, sent):
        bind(price, []).serve(ARTIFACT, url)
    assert sent == EXPECTED[:3]


@pytest.mark.parametrize("code", [1000, 1001, 1011])
def test_a_close_during_a_job_unwinds_it(code):
    log: list[str] = []
    worker = bind(read_price, log)
    with runtime(INVOKE, FOUND, code=code) as (url, sent):
        if code == 1011:
            with pytest.raises(ConnectionClosedError):
                worker.serve(ARTIFACT, url)
        else:
            worker.serve(ARTIFACT, url)
    assert log == ["total ends"]
    assert sent == EXPECTED[:3]


def test_an_interrupt_unwinds_the_job_and_sends_nothing():
    log: list[str] = []

    def price(ctx: Context, zone: str) -> int:
        raise KeyboardInterrupt

    with runtime(INVOKE, FOUND) as (url, sent), pytest.raises(KeyboardInterrupt):
        bind(price, log).serve(ARTIFACT, url)
    assert log == ["total ends"]
    assert sent == EXPECTED[:2]


def test_an_invalid_artifact_fails_before_the_worker_connects():
    with pytest.raises(SessionClosed, match="CODE_INVALID_ARTIFACT"):
        Worker().serve(b"\xff", "ws://127.0.0.1:1/connect")


def test_a_callback_is_a_plain_function_and_a_name_has_only_one():
    async def later(ctx: Context) -> int:
        return 0

    worker = Worker()
    with pytest.raises(TypeError, match="plain function"):
        worker.compute(later)
    worker.compute(read_price)
    with pytest.raises(ValueError, match="already has a callback"):
        worker.compute(read_price)
