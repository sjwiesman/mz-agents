"""The SDK endpoint over HTTP."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Coroutine
from datetime import timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import BaseModel
from starlette.testclient import TestClient

from mz_workflows import (
    Endpoint,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    PermanentError,
    RetryableError,
    UsageError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.protocol import (
    ACT_RESPONSE,
    MAX_BATCH,
    OBSERVE_RESPONSE,
    ActFailure,
    InvokeResponse,
    ObserveFailure,
    wire,
)
from mz_workflows.protocol.keys import row_key
from mz_workflows.sdk.timescale import scaled
from tests.protocol.fixtures import OUT
from tests.sdk import blender_app

H = {"Mz-Agents-Protocol": "1"}


@pytest.fixture
def client() -> TestClient:
    return TestClient(blender_app.ENDPOINT.app())


def fixture(name: str) -> dict:
    return json.loads((OUT / name).read_text())


def batch(c: TestClient, path: str, *requests: dict, **extra: object) -> list[dict]:
    """POSTs `requests` as one batch and returns its results."""
    r = c.post(path, headers=H, json={"protocol": 1, "requests": list(requests), **extra})
    assert r.status_code == 200, r.text
    results = r.json()["results"]
    assert len(results) == len(requests)
    return results


def one(c: TestClient, path: str, request: dict) -> dict:
    """The response to `request` sent as a batch of one."""
    (item,) = batch(c, path, request)
    return item["response"]


def test_requires_protocol_header(client: TestClient) -> None:
    r = client.get("/manifest")
    assert r.status_code == 426 and r.json()["error"]["supported"] == [1]
    assert client.get("/manifest", headers={"Mz-Agents-Protocol": "0"}).status_code == 426
    assert client.get("/manifest", headers={"Mz-Agents-Protocol": "7"}).status_code == 426
    assert client.get("/healthz").status_code == 200


def test_manifest(client: TestClient) -> None:
    r = client.get("/manifest", headers=H)
    assert r.status_code == 200 and r.json()["code_version"] == blender_app.CODE_VERSION


def test_secret() -> None:
    ep = Endpoint(blender_app.ENDPOINT.workflows, code_version="v", secret="s3cret")
    c = TestClient(ep.app())
    assert c.get("/manifest", headers=H).status_code == 401
    assert c.get("/manifest", headers={**H, "Authorization": "Bearer wrong"}).status_code == 401
    assert c.get("/manifest", headers={**H, "Authorization": "Bearer s3cret"}).status_code == 200


def test_invoke_round_trip(client: TestClient) -> None:
    fx = fixture("05-run3-r2-pending-approval.json")
    res = one(client, "/invoke", fx["request"])
    assert InvokeResponse.model_validate(res) == InvokeResponse.model_validate(fx["response"])


def test_invoke_item_errors_do_not_fail_the_batch(client: TestClient) -> None:
    """Each refusal answers its own item, in order, beside the items that ran."""
    req = fixture("01-run1-r1-needs.json")["request"]
    other = fixture("05-run3-r2-pending-approval.json")
    results = batch(
        client,
        "/invoke",
        {**req, "workflow": "nope"},
        {**req, "step": "run"},  # No such field.
        {**req, "code_version": "other"},
        other["request"],
    )
    assert [r.get("error", {}).get("type") for r in results] == ["not_found", "bad_request", "code_version", None]
    assert InvokeResponse.model_validate(results[3]["response"]) == InvokeResponse.model_validate(other["response"])


def test_malformed_batches_are_refused_whole(client: TestClient) -> None:
    req = fixture("01-run1-r1-needs.json")["request"]
    assert client.post("/invoke", headers=H, json={"protocol": 1}).status_code == 400
    assert client.post("/invoke", headers=H, json=req).status_code == 400  # A request, not a batch.
    assert client.post("/invoke", headers=H, content=b"not json").status_code == 400
    bad_deadline = {"protocol": 1, "deadline_ms": -1, "requests": [req]}
    assert client.post("/invoke", headers=H, json=bad_deadline).status_code == 400
    r = client.post("/observe", headers=H, json={"protocol": 1, "requests": [{}] * (MAX_BATCH + 1)})
    assert r.status_code == 413 and r.json()["error"]["type"] == "too_large"


def test_observe(client: TestClient) -> None:
    fx = fixture("10-observable-track-ok.json")
    assert one(client, "/observe", fx["request"]) == fx["response"]
    (item,) = batch(client, "/observe", {**fx["request"], "version": "1"})
    assert item["error"]["type"] == "not_found"


def test_act(client: TestClient) -> None:
    blender_app.SENT.clear()
    fx = fixture("08-act-email-ok.json")
    r = client.post("/act", headers=H, json=fx["request"])
    assert r.json() == fx["response"]
    assert [("email.send", fx["request"]["args"], fx["request"]["idempotency_key"])] == blender_app.SENT


# --- failure classification ---------------------------------------------------------


WRITES: list[str] = []


def _failing_endpoint(exc: Exception, retryable: tuple[type[BaseException], ...] = ()) -> TestClient:
    @action("a.idem", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)), retryable=retryable)
    def idem(args: dict, idempotency_key: str) -> None:
        WRITES.append(idempotency_key)  # The write happens, then the body raises.
        raise exc

    @action("a.once", key=("id",), idempotency=NotIdempotent(), retryable=retryable)
    def once(args: dict, idempotency_key: str) -> None:
        WRITES.append(idempotency_key)
        raise exc

    @observable("t.flaky")
    def flaky(x: str) -> str:
        raise exc

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], actions=[idem, once], observables=[flaky], code_version="v").app())


def _act(c: TestClient, name: str) -> str:
    eid = "0" * 32
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": name,
        "effect_id": eid,
        "idempotency_key": eid,
        "args": {"id": "1"},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    assert isinstance(res, ActFailure)
    return res.error_class


def _observe(c: TestClient) -> str:
    body = {
        "protocol": 1,
        "workflow": "w",
        "observable": "t.flaky",
        "version": "1",
        "args": ["x"],
        "fingerprint": "0" * 32,
        "attempt": 1,
    }
    res = OBSERVE_RESPONSE.validate_python(one(c, "/observe", body))
    assert isinstance(res, ObserveFailure)
    return res.error_class


@pytest.mark.parametrize(
    "exc, idempotent, not_idempotent, observable_class",
    [
        (RetryableError("x"), "retryable", "retryable", "retryable"),
        (PermanentError("x"), "permanent", "permanent", "permanent"),
        (OutcomeUnknownError("x"), "unknown", "unknown", "retryable"),
        (ConnectionResetError("x"), "unknown", "unknown", "retryable"),
        (TimeoutError("x"), "unknown", "unknown", "retryable"),
    ],
)
def test_failure_classes(exc: Exception, idempotent: str, not_idempotent: str, observable_class: str) -> None:
    """An exception the action does not classify may hide a write, so it is `unknown` for both classes."""
    c = _failing_endpoint(exc)
    assert _act(c, "a.idem") == idempotent
    assert _act(c, "a.once") == not_idempotent
    assert _observe(c) == observable_class


def test_a_listed_retryable_type_is_retryable() -> None:
    c = _failing_endpoint(ConnectionRefusedError("x"), retryable=(ConnectionRefusedError,))
    assert _act(c, "a.idem") == "retryable"
    assert _act(c, "a.once") == "retryable"
    # An unlisted sibling stays unknown.
    assert _act(_failing_endpoint(TimeoutError("x"), retryable=(ConnectionRefusedError,)), "a.idem") == "unknown"


@pytest.mark.parametrize(
    "permanent, retryable",
    [((ValueError,), (ValueError,)), ((ConnectionError,), (ConnectionRefusedError,)), ((KeyError,), (LookupError,))],
)
def test_permanent_and_retryable_must_not_overlap(
    permanent: tuple[type[BaseException], ...], retryable: tuple[type[BaseException], ...]
) -> None:
    with pytest.raises(UsageError, match="overlap"):

        @action("a.both", key=("id",), permanent=permanent, retryable=retryable)
        def both(args: dict, idempotency_key: str) -> None: ...


# --- review issue 4: classification before the body runs, and threading ---------------


class Amount(BaseModel):
    id: str
    n: int


def _classifying_endpoint(calls: list) -> TestClient:
    @action("a.once", key=("id",), idempotency=NotIdempotent())
    def once(args: Amount, idempotency_key: str) -> object:
        calls.append(args)
        return object()  # No JSON form.

    @observable("t.add")
    def add(a: int, b: int) -> int:
        calls.append((a, b))
        return a + b

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], actions=[once], observables=[add], code_version="v").app())


def test_undecodable_action_args_are_permanent_and_never_run() -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": "a.once",
        "effect_id": "0" * 32,
        "idempotency_key": "0" * 32,
        "args": {"id": "1", "n": "not a number"},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    assert res.status == "error" and res.error_class == "permanent" and calls == []


def test_an_action_that_ran_is_ok_even_if_its_result_has_no_json_form() -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": "a.once",
        "effect_id": "0" * 32,
        "idempotency_key": "0" * 32,
        "args": {"id": "1", "n": 2},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    assert res.status == "ok" and res.result is None and len(calls) == 1


@pytest.mark.parametrize("args", [[1], [1, 2, 3], [1, "x"]])
def test_bad_observable_arguments_are_permanent_and_never_run(args: list) -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "observable": "t.add",
        "version": "1",
        "args": args,
        "fingerprint": "0" * 32,
        "attempt": 1,
    }
    res = OBSERVE_RESPONSE.validate_python(one(c, "/observe", body))
    assert res.status == "error" and res.error_class == "permanent" and calls == []


def test_sync_bodies_do_not_block_the_event_loop() -> None:
    """A sync observable sleeping in one request must not delay another request."""
    started, release = threading.Event(), threading.Event()

    @observable("t.block")
    def block(x: str) -> str:
        started.set()
        release.wait(5)
        return x

    @observable("t.quick")
    async def quick(x: str) -> str:
        return x

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    app = Endpoint([wf], observables=[block, quick], code_version="v").app()

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://e") as http:

            def body(name: str) -> dict:
                return {
                    "protocol": 1,
                    "workflow": "w",
                    "observable": name,
                    "version": "1",
                    "args": ["x"],
                    "fingerprint": "0" * 32,
                    "attempt": 1,
                }

            def post(name: str) -> Coroutine[Any, Any, httpx.Response]:
                return http.post("/observe", headers=H, json={"protocol": 1, "requests": [body(name)]})

            slow = asyncio.create_task(post("t.block"))
            await asyncio.to_thread(started.wait, 5)
            fast = await asyncio.wait_for(post("t.quick"), timeout=2)
            assert fast.json()["results"][0]["response"]["status"] == "ok" and not slow.done()
            release.set()
            assert (await slow).json()["results"][0]["response"]["result"] == "x"

    asyncio.run(scenario())


# --- review issue 5: numeric values keep their exact digits ---------------------------


class Debit(BaseModel):
    id: str
    amount: Decimal


def test_numerics_round_trip_exactly_through_the_endpoint() -> None:
    """A numeric read from Materialize reaches user code as a Decimal. The output
    goes back as an exact JSON number, and effect args built from it keep every
    digit."""

    class Ledger(BaseModel):
        balance: Decimal

    ledger = view("s.ledger", key="id", row=Ledger)

    @action("ledger.debit", key=("id",))
    def debit(args: Debit, idempotency_key: str) -> None: ...

    seen: list = []
    wf = Workflow("w")

    @wf.run
    def go(ctx, inp) -> object:
        row = ctx.rows(ledger, fields=("balance",)).get("acct")
        seen.append(row.balance)
        ctx.commit(debit, {"id": "acct", "amount": row.balance - Decimal("0.10")})
        return {"balance": row.balance}

    c = TestClient(Endpoint([wf], actions=[debit], views=[ledger], code_version="v").app())
    balance = row_key("s.ledger", "acct", "balance")
    # 12345678901234567.01 has more digits than a double carries.

    def post(absent: list[str]):
        raw = (
            '{"protocol": 1, "invocation_id": "00000000-0000-0000-0000-000000000000", "round": 1, '
            '"code_version": "v", "workflow": "w", "case_id": "c", "reason": "t", '
            '"read_at": 1793905200000, "timers": {}, '
            f'"snapshot": {{"values": {{"input:w/c": {{}}, "{balance}": 12345678901234567.01}}, '
            f'"absent": {json.dumps(absent)}}}}}'
        )
        raw = '{"protocol": 1, "requests": [' + raw + "]}"
        return c.post("/invoke", headers={**H, "content-type": "application/json"}, content=raw)

    # The first round asks for the debit's outcome: it was never sent.
    missing = wire.loads(post([]).content)["results"][0]["response"]["missing"]
    r = post(missing)
    assert seen == [Decimal("12345678901234567.01")] * 2
    assert '"balance":12345678901234567.01' in r.text  # the output, as an exact number
    assert '"amount":"12345678901234566.91"' in r.text  # the effect's args, every digit kept
    res = wire.loads(r.content)["results"][0]["response"]
    assert res["status"] == "done" and res["output"]["balance"] == Decimal("12345678901234567.01")


# --- batches --------------------------------------------------------------------------


def _observe_request(name: str, arg: str, n: int = 0) -> dict:
    return {
        "protocol": 1,
        "workflow": "w",
        "observable": name,
        "version": "1",
        "args": [arg],
        "fingerprint": f"{n:032x}",
        "attempt": 1,
    }


def _sleepy_endpoint(seconds: float) -> TestClient:
    @observable("t.sleep")
    def sleep(x: str) -> str:
        time.sleep(seconds)
        return x

    @observable("t.nap")
    async def nap(x: str) -> str:
        await asyncio.sleep(seconds)
        return x

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], observables=[sleep, nap], code_version="v").app())


def test_observables_of_a_batch_run_concurrently() -> None:
    """Ten sync observables sleeping 0.2 s answer in about 0.2 s, not 2 s."""
    c = _sleepy_endpoint(0.2)
    started = time.monotonic()
    results = batch(c, "/observe", *(_observe_request("t.sleep", str(i), i) for i in range(10)))
    assert time.monotonic() - started < 1.0
    assert [r["response"]["result"] for r in results] == [str(i) for i in range(10)]


def test_an_observable_past_the_deadline_is_answered_deadline() -> None:
    c = _sleepy_endpoint(5)
    started = time.monotonic()
    (item,) = batch(c, "/observe", _observe_request("t.nap", "x"), deadline_ms=100)
    assert item["error"]["type"] == "deadline" and time.monotonic() - started < 2


def test_invoke_items_not_started_by_the_deadline_are_answered_deadline(client: TestClient) -> None:
    req = fixture("01-run1-r1-needs.json")["request"]
    (item,) = batch(client, "/invoke", req, deadline_ms=0)
    assert item["error"]["type"] == "deadline"


def test_invoke_items_keep_the_time_scale() -> None:
    """Every body of a batch runs under the time scale the endpoint was called with: at 1/3600 a one-hour
    sleep fires one second after the snapshot."""
    wf = Workflow("w")

    @wf.run
    async def go(ctx, inp) -> object:
        await ctx.sleep(timedelta(hours=1), name="nap")

    ep = Endpoint([wf], code_version="v")
    raw = fixture("01-run1-r1-needs.json")["request"]

    def request(case: str) -> dict:
        snapshot = {"values": {f"input:w/{case}": None}, "absent": [f"after:w/{case}/nap"]}
        return {**raw, "workflow": "w", "case_id": case, "code_version": "v", "snapshot": snapshot, "timers": {}}

    async def scenario() -> list[int | None]:
        transport = httpx.ASGITransport(app=ep.app())
        async with httpx.AsyncClient(transport=transport, base_url="http://e") as http:
            body = {"protocol": 1, "requests": [request("a"), request("b")]}
            r = await http.post("/invoke", headers=H, json=body)
        responses = [InvokeResponse.model_validate(item["response"]) for item in r.json()["results"]]
        return [next(rd.fire_at for rd in res.reads if rd.key.startswith("after:")) for res in responses]

    with scaled(1 / 3600):
        fires = asyncio.run(scenario())
    assert fires == [raw["read_at"] + 1000] * 2
