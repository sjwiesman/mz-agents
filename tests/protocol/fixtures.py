"""Builds the golden protocol fixtures for the broken-blender trace (protocol §10).

Run `uv run python -m tests.protocol.fixtures` to regenerate tests/protocol/blender/.
`test_fixtures.py` fails if the files on disk differ from what this builds.

Each file is {"kind", "description", "request", "response"}, where kind is one of
manifest, invoke, observable, act, invoke_batch, observe_batch. An invoke or observable fixture is
one item of a batch; the batch fixtures show the envelopes `/invoke` and `/observe`
carry, with item errors beside answered items. Fingerprints and effect IDs are computed with the
real identity functions, so the fixtures double as identity test vectors.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from mz_workflows.protocol import (
    ActFailure,
    ActRequest,
    Approval,
    BatchItem,
    BatchItemError,
    BatchResults,
    Call,
    Effect,
    ErrorInfo,
    InvokeBatch,
    InvokeRequest,
    InvokeResponse,
    LogEntry,
    ObserveBatch,
    ObserveCall,
    ObserveFailure,
    ObserveRequest,
    Ok,
    Read,
    Snapshot,
    approval_fingerprint,
    call_fingerprint,
    effect_key,
)
from mz_workflows.protocol.identity import commit_effect_id, obligation_id
from mz_workflows.protocol.keys import (
    obligation_key,
    outcome_key,
    race_key,
    released_key,
    result_key,
    row_key,
)
from mz_workflows.sdk.declarations import Observable
from tests.sdk import blender_app as app

OUT = Path(__file__).parent / "blender"

WF = "order_exception"
CODE_VERSION = app.CODE_VERSION
T0 = 1793905200000
HOUR = 3_600_000

TICKETS = "support.open_tickets"
ORDERS = "support.orders"
PAYMENTS = "payments.payment_state"
POLICY = "support.refund_policy"


def _call(observable: Observable, *args: Any) -> ObserveCall:
    """The request `ctx.observe(observable, *args)` makes."""
    return ObserveCall(kind="observe", observable=observable.name, version=observable.version, args=list(args))


def _iid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"mz-workflows/fixtures/{name}"))


MANIFEST = app.ENDPOINT.manifest()


# The world, as the snapshot shows it.
def _case_row(case_id: str, order_id: str, body: str) -> dict[str, Any]:
    return {
        row_key(TICKETS, case_id, "order_id"): order_id,
        row_key(TICKETS, case_id, "customer_id"): "cust-9",
        row_key(TICKETS, case_id, "channel"): "email",
        row_key(TICKETS, case_id, "body"): body,
    }


CASE = "case-3"
CASE_ROW = _case_row(CASE, "o-3", "My blender arrived broken")
ORDER_KEYS = {
    row_key(ORDERS, "o-3", "total_cents"): 30000,
    row_key(ORDERS, "o-3", "tracking_no"): "TRK-3",
}
PAY_REFUNDED = row_key(PAYMENTS, "o-3", "refunded_cents")
PAY_CHARGEBACK = row_key(PAYMENTS, "o-3", "open_chargeback")
POLICY_LIMIT = row_key(POLICY, "default", "auto_limit_cents")

INTENT = {"kind": "damaged", "claims": ["arrived broken"]}
TICKET = app.Ticket(order_id="o-3", customer_id="cust-9", channel="email", body="My blender arrived broken")
CLASSIFY = _call(app.classify, app.classify_prompt(TICKET))
CLASSIFY_FP = call_fingerprint(WF, CASE, CLASSIFY)

DECIDE = _call(app.decide, app.decide_prompt(app.Intent(**INTENT)))
DECIDE_FP = call_fingerprint(WF, CASE, DECIDE)
REMEDY = {"kind": "refund", "amount_cents": 30000, "rationale": "damaged on arrival"}

MATERIAL = {"kind": "refund", "amount_cents": 30000}
APPROVAL_FP = approval_fingerprint(WF, CASE, "refund", MATERIAL)
APPROVAL_RACE = race_key(WF, CASE, "refund")

REPLY_REMEDY = {"kind": "reply_only", "amount_cents": 0, "rationale": "a chargeback is in progress"}

BODY = _call(app.write_reply, app.reply_prompt("email", "a chargeback is in progress"))
BODY_FP = call_fingerprint(WF, CASE, BODY)
EMAIL_TEXT = "We can't issue a refund while a chargeback is open with your bank."


EMAIL_ARGS = {"case_id": CASE, "purpose": "resolution", "customer_id": "cust-9", "body": EMAIL_TEXT}
EMAIL_KEY = effect_key(["case_id", "purpose"], EMAIL_ARGS)
EMAIL_OBL = obligation_id("email.send", EMAIL_KEY, {"workflow": WF, "row": CASE})
EMAIL_ID = commit_effect_id(EMAIL_OBL)
# The outcome of the args' maintained effect: `ctx.commit` reads it to find one the case maintains.

TRIAGED = LogEntry(msg="triaged", fields={"intent": "damaged"})


def _invoke(
    name: str,
    description: str,
    *,
    invocation: str,
    round: int,
    reason: str,
    read_at: int,
    values: dict[str, Any],
    absent: list[str] | None = None,
    timers: dict[str, int] | None = None,
    response: InvokeResponse,
    case_id: str = CASE,
) -> tuple[str, dict]:
    request = InvokeRequest(
        protocol=1,
        invocation_id=_iid(invocation),
        round=round,
        code_version=CODE_VERSION,
        workflow=WF,
        case_id=case_id,
        reason=reason,
        read_at=read_at,
        snapshot=Snapshot(values=values, absent=absent or []),
        timers=timers or {},
    )
    return name, {"kind": "invoke", "description": description, "request": request, "response": response}


def _reads(*keys: str) -> list[Read]:
    return [Read(key=k) for k in keys]


def build() -> dict[str, dict]:
    fixtures: dict[str, dict] = {
        "00-manifest.json": {"kind": "manifest", "description": "GET /manifest", "response": MANIFEST},
    }

    def add(item: tuple[str, dict]) -> None:
        fixtures[item[0]] = item[1]

    first = {**CASE_ROW, **ORDER_KEYS}
    add(
        _invoke(
            "01-run1-r1-needs.json",
            "New case. Warm snapshot is the case row, the body's input. The read of the order row misses: needs.",
            invocation="run-1",
            round=1,
            reason="new case",
            read_at=T0,
            values=CASE_ROW,
            response=InvokeResponse(protocol=1, status="needs", missing=list(ORDER_KEYS)),
        )
    )
    add(
        _invoke(
            "02-run1-r2-needs.json",
            "Same read_at. The classify call's result key is unknown: needs.",
            invocation="run-1",
            round=2,
            reason="new case",
            read_at=T0,
            values=first,
            response=InvokeResponse(protocol=1, status="needs", missing=[result_key(CLASSIFY_FP)]),
        )
    )
    add(
        _invoke(
            "03-run1-r3-pending.json",
            "The result is absent, so the body waits. The run is recorded with its call.",
            invocation="run-1",
            round=3,
            reason="new case",
            read_at=T0,
            values=first,
            absent=[result_key(CLASSIFY_FP)],
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=_reads(*CASE_ROW, *ORDER_KEYS, result_key(CLASSIFY_FP)),
                calls=[Call(fingerprint=CLASSIFY_FP, kind="observe", request=CLASSIFY)],
                suspended_on=[result_key(CLASSIFY_FP)],
            ),
        )
    )

    classified = {
        **first,
        result_key(CLASSIFY_FP): {"result": INTENT, "error": None},
        PAY_REFUNDED: 0,
        PAY_CHARGEBACK: False,
        POLICY_LIMIT: 20000,
    }
    before_decide = [*CASE_ROW, *ORDER_KEYS, result_key(CLASSIFY_FP), PAY_REFUNDED, PAY_CHARGEBACK, POLICY_LIMIT]
    add(
        _invoke(
            "04-run2-r3-pending.json",
            "The classify answer landed and broke the read of result:<classify>. The body re-runs from the top: the "
            "answer is a ledger hit. Rounds 1 and 2 fetched the payment state and the policy, and the decide call's "
            "result is absent.",
            invocation="run-2",
            round=3,
            reason=f"read {result_key(CLASSIFY_FP)}",
            read_at=T0 + 1500,
            values=classified,
            absent=[result_key(DECIDE_FP)],
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=_reads(*before_decide, result_key(DECIDE_FP)),
                calls=[Call(fingerprint=DECIDE_FP, kind="observe", request=DECIDE)],
                logs=[TRIAGED],
                suspended_on=[result_key(DECIDE_FP)],
            ),
        )
    )

    decided = {**classified, result_key(DECIDE_FP): {"result": REMEDY, "error": None}}
    approval_deadline = T0 + 4000 + 4 * HOUR
    add(
        _invoke(
            "05-run3-r2-pending-approval.json",
            "The decide answer landed; round 1 asked for the race key. $300 is over the $200 limit, so the body asks "
            "a person, with a 4h timeout: it reads only the race key, whose ref is the answer.",
            invocation="run-3",
            round=2,
            reason=f"read {result_key(DECIDE_FP)}",
            read_at=T0 + 4000,
            values=decided,
            absent=[APPROVAL_RACE],
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=[
                    *_reads(*before_decide, result_key(DECIDE_FP)),
                    Read(key=APPROVAL_RACE, fire_at=approval_deadline, ref=result_key(APPROVAL_FP)),
                ],
                approvals=[
                    Approval(fingerprint=APPROVAL_FP, name="refund", queue="refunds", show=REMEDY, material=MATERIAL)
                ],
                logs=[TRIAGED, LogEntry(msg="awaiting approval", fields={"amount_cents": 30000})],
                suspended_on=[APPROVAL_RACE],
            ),
        )
    )
    chargeback = {**decided, PAY_CHARGEBACK: True}
    add(
        _invoke(
            "06-run4-r2-pending-reply.json",
            "A chargeback broke a premise. The decide call is a ledger hit; guard turns the refund into reply_only, "
            "so the approval is no longer requested and leaves the queue. The deadline is carried in timers. Round 1 "
            "asked for the reply call's result, which is absent.",
            invocation="run-4",
            round=2,
            reason=f"read {PAY_CHARGEBACK}",
            read_at=T0 + 60000,
            values=chargeback,
            absent=[APPROVAL_RACE, result_key(BODY_FP)],
            timers={APPROVAL_RACE: approval_deadline},
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=_reads(*before_decide, result_key(DECIDE_FP), result_key(BODY_FP)),
                calls=[Call(fingerprint=BODY_FP, kind="observe", request=BODY)],
                logs=[TRIAGED],
                suspended_on=[result_key(BODY_FP)],
            ),
        )
    )

    replied = {**chargeback, result_key(BODY_FP): {"result": EMAIL_TEXT, "error": None}}
    reply_reads = _reads(
        *before_decide,
        result_key(DECIDE_FP),
        result_key(BODY_FP),
        obligation_key(EMAIL_OBL),
        released_key(EMAIL_ID),
        outcome_key(EMAIL_ID),
    )
    add(
        _invoke(
            "07-run5-r2-pending-effect.json",
            "The reply answer landed; round 1 asked for the outcome keys. The email is committed, under an ID scoped "
            "to the case and its business key, and the body waits on its outcome. ctx.commit reads the released: key "
            "of the issue it names, not its outcome. The runtime sets ready_at = read_at + 2s.",
            invocation="run-5",
            round=2,
            reason=f"read {result_key(BODY_FP)}",
            read_at=T0 + 62000,
            values=replied,
            absent=[obligation_key(EMAIL_OBL), released_key(EMAIL_ID), outcome_key(EMAIL_ID)],
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=reply_reads,
                effects=[
                    Effect(
                        effect_id=EMAIL_ID,
                        action="email.send",
                        key=EMAIL_KEY,
                        args=EMAIL_ARGS,
                        mode="commit",
                        obligation=EMAIL_OBL,
                    )
                ],
                logs=[TRIAGED],
                suspended_on=[outcome_key(EMAIL_ID)],
            ),
        )
    )
    fixtures["08-act-email-ok.json"] = {
        "kind": "act",
        "description": "The effect settled and was admitted. First attempt; the provider accepts it.",
        "request": ActRequest(
            protocol=1,
            workflow=WF,
            action="email.send",
            effect_id=EMAIL_ID,
            idempotency_key=EMAIL_ID,
            args=EMAIL_ARGS,
            attempt=1,
        ),
        "response": Ok(status="ok", result={"message_id": "msg-77"}),
    }
    add(
        _invoke(
            "09-run6-done.json",
            "outcome:<email> = confirmed broke the read. The awaited email is a hit, carrying the action's result; "
            "the body returns ctx.end(remedy), which finishes the case. The email is still emitted: a run that stops "
            "emitting an unsent commit withdraws it.",
            invocation="run-6",
            round=1,
            reason=f"read {outcome_key(EMAIL_ID)}",
            read_at=T0 + 66000,
            values={
                **replied,
                outcome_key(EMAIL_ID): {"state": "confirmed", "result": {"message_id": "msg-77"}, "error": None},
            },
            absent=[obligation_key(EMAIL_OBL), released_key(EMAIL_ID)],
            response=InvokeResponse(
                protocol=1,
                status="done",
                reads=reply_reads,
                output=REPLY_REMEDY,
                finished=True,
                effects=[
                    Effect(
                        effect_id=EMAIL_ID,
                        action="email.send",
                        key=EMAIL_KEY,
                        args=EMAIL_ARGS,
                        mode="commit",
                        obligation=EMAIL_OBL,
                    )
                ],
                logs=[TRIAGED],
            ),
        )
    )

    # Beyond the trace: an observation, an act failure, and a refund effect.
    track_args = ["TRK-3"]
    track = ObserveCall(
        kind="observe", observable="carrier.track", version="2", args=track_args, expire_after_ms=600000
    )
    fixtures["10-observable-track-ok.json"] = {
        "kind": "observe",
        "description": "An observation from open_calls. expire_after_ms is not part of the fingerprint.",
        "request": ObserveRequest(
            protocol=1,
            workflow=WF,
            observable="carrier.track",
            version="2",
            args=track_args,
            fingerprint=call_fingerprint(WF, CASE, track),
            attempt=1,
        ),
        "response": Ok(status="ok", result={"status": "delivered"}),
    }
    fixtures["11-act-unknown.json"] = {
        "kind": "act",
        "description": "A not_idempotent action whose outcome is ambiguous: the effect goes to unknown, not retry.",
        "request": ActRequest(
            protocol=1,
            workflow=WF,
            action="email.send",
            effect_id=EMAIL_ID,
            idempotency_key=EMAIL_ID,
            args=EMAIL_ARGS,
            attempt=1,
        ),
        "response": ActFailure.model_validate(
            {
                "status": "error",
                "class": "unknown",
                "error": ErrorInfo(type="ConnectionReset", message="connection reset after request was sent"),
            }
        ),
    }

    small = "case-4"
    small_ticket = app.Ticket(order_id="o-4", customer_id="cust-9", channel="email", body="The lid is cracked")
    refund_args = {"order_id": "o-4", "amount_cents": 4000}
    refund_key = effect_key(["order_id"], refund_args)
    refund_obl = obligation_id("payments.refund", refund_key, {"workflow": WF, "row": small})
    refund_id = commit_effect_id(refund_obl)
    small_intent = {"kind": "damaged", "claims": ["lid cracked"]}
    small_classify_fp = call_fingerprint(WF, small, _call(app.classify, app.classify_prompt(small_ticket)))
    small_decide_fp = call_fingerprint(WF, small, _call(app.decide, app.decide_prompt(app.Intent(**small_intent))))
    small_values = {
        **_case_row(small, "o-4", small_ticket.body),
        row_key(ORDERS, "o-4", "total_cents"): 9000,
        row_key(ORDERS, "o-4", "tracking_no"): None,
        result_key(small_classify_fp): {"result": small_intent, "error": None},
        row_key(PAYMENTS, "o-4", "refunded_cents"): 0,
        row_key(PAYMENTS, "o-4", "open_chargeback"): False,
        POLICY_LIMIT: 20000,
        result_key(small_decide_fp): {
            "result": {"kind": "refund", "amount_cents": 4000, "rationale": "lid cracked"},
            "error": None,
        },
    }
    add(
        _invoke(
            "12-refund-pending-effect.json",
            "A $40 refund under the auto limit, committed as an effect the body awaits.",
            case_id=small,
            invocation="run-small",
            round=1,
            reason=f"read {result_key(small_decide_fp)}",
            read_at=T0 + 90000,
            values=small_values,
            absent=[obligation_key(refund_obl), released_key(refund_id), outcome_key(refund_id)],
            response=InvokeResponse(
                protocol=1,
                status="pending",
                reads=_reads(
                    *small_values, obligation_key(refund_obl), released_key(refund_id), outcome_key(refund_id)
                ),
                effects=[
                    Effect(
                        effect_id=refund_id,
                        action="payments.refund",
                        key=refund_key,
                        args=refund_args,
                        mode="commit",
                        obligation=refund_obl,
                    )
                ],
                logs=[TRIAGED],
                suspended_on=[outcome_key(refund_id)],
            ),
        )
    )

    needs, pending = fixtures["01-run1-r1-needs.json"], fixtures["12-refund-pending-effect.json"]
    stale = needs["request"].model_copy(update={"case_id": "case-7", "code_version": "v0"})
    fixtures["13-invoke-batch.json"] = {
        "kind": "invoke_batch",
        "description": "POST /invoke: three cases in one batch, answered in order. The third names a code version "
        "this endpoint does not serve and is refused alone, as a lone request would be with 409.",
        "request": InvokeBatch(protocol=1, deadline_ms=48000, requests=[needs["request"], pending["request"], stale]),
        "response": BatchResults(
            protocol=1,
            results=[
                BatchItem(response=_jsonable(needs["response"])),
                BatchItem(response=_jsonable(pending["response"])),
                BatchItem(
                    error=BatchItemError(
                        type="code_version", message=f"this endpoint serves {CODE_VERSION!r}, not 'v0'"
                    )
                ),
            ],
        ),
    }
    track_ok = fixtures["10-observable-track-ok.json"]
    bad = ObserveCall(kind="observe", observable="carrier.track", version="2", args=["TRK-3", "extra"])
    fixtures["14-observable-batch.json"] = {
        "kind": "observe_batch",
        "description": "POST /observe: two calls run concurrently and answered in order. The second passes two "
        "arguments to an observable that takes one, a permanent failure of that call alone.",
        "request": ObserveBatch(
            protocol=1,
            deadline_ms=48000,
            requests=[
                track_ok["request"],
                ObserveRequest(
                    protocol=1,
                    workflow=WF,
                    observable="carrier.track",
                    version="2",
                    args=bad.args,
                    fingerprint=call_fingerprint(WF, CASE, bad),
                    attempt=1,
                ),
            ],
        ),
        "response": BatchResults(
            protocol=1,
            results=[
                BatchItem(response=_jsonable(track_ok["response"])),
                BatchItem(
                    response=_jsonable(
                        ObserveFailure.model_validate(
                            {
                                "status": "error",
                                "class": "permanent",
                                "error": ErrorInfo(type="UsageError", message="carrier.track takes 1 arguments, not 2"),
                            }
                        )
                    )
                ),
            ],
        ),
    }
    return fixtures


def _jsonable(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json", by_alias=True, exclude_defaults=True)
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    return value


def render(fixture: dict) -> str:
    return json.dumps(_jsonable(fixture), indent=2, ensure_ascii=False) + "\n"


def write() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for old in OUT.glob("*.json"):
        old.unlink()
    for name, fixture in build().items():
        (OUT / name).write_text(render(fixture))
    print(f"wrote {len(list(OUT.glob('*.json')))} fixtures to {OUT}")


if __name__ == "__main__":
    write()
