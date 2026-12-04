"""EndpointClient coalesces `/observe` and `/invoke` requests into batches, against a mock endpoint."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Coroutine
from typing import Any

import httpx
import pytest

from mz_workflows.protocol import ObserveRequest, Ok
from mz_workflows.runtime.endpoints import EndpointClient, EndpointError, ItemFailed


def request(n: int, fingerprint: int | None = None) -> ObserveRequest:
    return ObserveRequest(
        protocol=1,
        workflow="w",
        observable="t",
        version="1",
        args=[n],
        fingerprint=f"{n if fingerprint is None else fingerprint:032x}",
        attempt=1,
    )


def echo(item: dict) -> dict:
    return {"response": {"status": "ok", "result": item["args"][0]}}


class Endpoint:
    """A mock `/observe` route. Records every batch it receives. `answer` maps a batch's requests to its
    httpx response; by default each item is echoed. While `hold` is clear, requests wait for it."""

    def __init__(self, answer: Callable[[list[dict]], httpx.Response] | None = None) -> None:
        self.batches: list[list[dict]] = []
        self.answer = answer or (lambda items: ok([echo(i) for i in items]))
        self.hold = asyncio.Event()
        self.hold.set()

    async def __call__(self, req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        assert set(body) == {"protocol", "deadline_ms", "requests"} and body["deadline_ms"] == 8000
        self.batches.append(body["requests"])
        await self.hold.wait()
        return self.answer(body["requests"])

    def client(self, **kw: Any) -> EndpointClient:
        return EndpointClient("http://e", transport=httpx.MockTransport(self), timeout=10, **kw)


def ok(results: list[dict]) -> httpx.Response:
    return httpx.Response(200, json={"protocol": 1, "results": results})


def run[T](coro: Callable[[], Coroutine[Any, Any, T]]) -> T:
    return asyncio.run(coro())


def test_concurrent_requests_share_batches() -> None:
    """While one batch is in flight, the requests that arrive wait and go out together, each answered with
    its own item."""
    ep = Endpoint()

    async def scenario() -> list:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(20)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        out = await asyncio.gather(*tasks)
        await client.close()
        return out

    out = run(scenario)
    assert [r.result for r in out] == list(range(20))
    assert len(ep.batches) < 20 and sum(len(b) for b in ep.batches) == 20
    assert [i["args"][0] for b in ep.batches for i in b] == list(range(20))  # Oldest first.


def test_a_batch_carries_at_most_the_route_maximum() -> None:
    ep = Endpoint()

    async def scenario() -> None:
        client = ep.client(max_in_flight=1, observe_batch=3)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(10)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        await asyncio.gather(*tasks)
        await client.close()

    run(scenario)
    assert max(len(b) for b in ep.batches) <= 3


def test_an_item_error_fails_only_its_item() -> None:
    def answer(items: list[dict]) -> httpx.Response:
        return ok(
            [
                {"error": {"type": "not_found", "message": "no"}}
                if i["args"][0] == 1
                else {"error": {"type": "internal", "message": "boom"}}
                if i["args"][0] == 2
                else echo(i)
                for i in items
            ]
        )

    ep = Endpoint(answer)

    async def scenario() -> list:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(4)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        out = await asyncio.gather(*tasks, return_exceptions=True)
        await client.close()
        return out

    out = run(scenario)
    assert isinstance(out[0], Ok) and isinstance(out[3], Ok)
    assert isinstance(out[1], EndpointError) and out[1].status == 404
    assert isinstance(out[2], ItemFailed) and isinstance(out[2], httpx.HTTPError)


def test_a_deadline_item_is_a_timeout() -> None:
    ep = Endpoint(lambda items: ok([{"error": {"type": "deadline", "message": "late"}} for _ in items]))

    async def scenario() -> None:
        client = ep.client()
        with pytest.raises(httpx.ReadTimeout):
            await client.observe(request(0))
        await client.close()

    run(scenario)


def test_a_lost_batch_fails_every_item_and_their_retries_go_alone() -> None:
    lost = [True]

    def answer(items: list[dict]) -> httpx.Response:
        if lost[0] and len(items) > 1:
            lost[0] = False
            return httpx.Response(503, json={"error": "down"})
        return ok([echo(i) for i in items])

    ep = Endpoint(answer)

    async def scenario() -> tuple[list, list]:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(4)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        first = await asyncio.gather(*tasks, return_exceptions=True)
        ep.batches.clear()
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(4)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        second = await asyncio.gather(*tasks)
        await client.close()
        return first, second

    first, second = run(scenario)
    # The first request goes out at once, alone; the other three wait and share the batch that is lost.
    assert isinstance(first[0], Ok) and all(isinstance(e, httpx.HTTPStatusError) for e in first[1:])
    assert [r.result for r in second] == [0, 1, 2, 3]
    assert [len(b) for b in ep.batches] == [1, 1, 1, 1]


def test_too_large_splits_the_batch() -> None:
    def answer(items: list[dict]) -> httpx.Response:
        if len(items) > 2:
            return httpx.Response(413, json={"error": {"type": "too_large", "message": "big"}})
        return ok([echo(i) for i in items])

    ep = Endpoint(answer)

    async def scenario() -> list:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i))) for i in range(6)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        out = await asyncio.gather(*tasks)
        await client.close()
        return out

    out = run(scenario)
    assert [r.result for r in out] == list(range(6))
    assert any(len(b) > 2 for b in ep.batches) and all(len(b) <= 2 for b in ep.batches[-3:])


def test_a_batch_never_carries_one_identity_twice() -> None:
    ep = Endpoint()

    async def scenario() -> list:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        tasks = [asyncio.create_task(client.observe(request(i, fingerprint=0))) for i in range(3)]
        await asyncio.sleep(0.05)
        ep.hold.set()
        out = await asyncio.gather(*tasks)
        await client.close()
        return out

    out = run(scenario)
    assert [r.result for r in out] == [0, 1, 2]
    assert all(len({i["fingerprint"] for i in b}) == len(b) for b in ep.batches)
    assert len(ep.batches) == 3


def test_a_cancelled_request_is_not_sent() -> None:
    ep = Endpoint()

    async def scenario() -> None:
        client = ep.client(max_in_flight=1)
        ep.hold.clear()
        first = asyncio.create_task(client.observe(request(0)))
        await asyncio.sleep(0.02)
        gone = asyncio.create_task(client.observe(request(1)))
        kept = asyncio.create_task(client.observe(request(2)))
        await asyncio.sleep(0.02)
        gone.cancel()
        ep.hold.set()
        got_first, got_kept = await first, await kept
        assert isinstance(got_first, Ok) and isinstance(got_kept, Ok)
        assert got_first.result == 0 and got_kept.result == 2
        await client.close()

    run(scenario)
    assert [i["args"][0] for b in ep.batches for i in b] == [0, 2]
