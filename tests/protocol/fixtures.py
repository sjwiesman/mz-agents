"""Builds the golden protocol fixtures for the broken-blender trace (protocol §10).

Run `uv run python -m tests.protocol.fixtures` to regenerate tests/protocol/blender/.
`test_fixtures.py` fails if the files on disk differ from what this builds.

Each file is {"kind", "description", "request", "response"}, where kind is one of
manifest, invoke, tool, act. Fingerprints and effect IDs are computed with the
real identity functions, so the fixtures double as identity test vectors.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from mz_agents.protocol import (
    ActFailure,
    ActRequest,
    Approval,
    Call,
    Effect,
    ErrorInfo,
    InvokeRequest,
    InvokeResponse,
    LogEntry,
    Manifest,
    ModelCallRequest,
    Ok,
    Read,
    Snapshot,
    ToolCallRequest,
    ToolRequest,
    Write,
    approval_fingerprint,
    call_fingerprint,
    effect_id,
    effect_key,
)
from mz_agents.protocol.keys import (
    output_key,
    outcome_key,
    race_key,
    result_key,
    row_key,
)

OUT = Path(__file__).parent / "blender"

WF = "order_exception"
CODE_VERSION = "2026-11-05.1"
MODELS = {"default": "fake-1"}
T0 = 1793905200000
HOUR = 3_600_000

TICKETS = "support.open_tickets"
ORDERS = "support.orders"
PAYMENTS = "payments.payment_state"
POLICY = "support.refund_policy"


def _iid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"mz-agents/fixtures/{name}"))


MANIFEST = Manifest.model_validate(
    {
        "protocol": 0,
        "sdk": {"name": "mz-agents-python", "version": "0.0.1"},
        "code_version": CODE_VERSION,
        "workflows": [
            {
                "name": WF,
                "cases": {
                    "relation": TICKETS,
                    "key": "case_id",
                    "columns": ["order_id", "customer_id", "channel", "body"],
                },
                "steps": [
                    {"name": "triage", "after": None},
                    {"name": "resolve", "after": "triage"},
                    {"name": "reply", "after": "resolve"},
                ],
                "views": [
                    {"relation": ORDERS, "key": "order_id", "columns": ["total_cents", "tracking_no"]},
                    {"relation": PAYMENTS, "key": "order_id", "columns": ["refunded_cents", "open_chargeback"]},
                    {"relation": POLICY, "key": None, "columns": ["auto_limit_cents"]},
                ],
                "uses": {"actions": ["payments.refund", "email.send"], "tools": ["carrier.track"]},
            }
        ],
        "actions": [
            {
                "name": "payments.refund",
                "key": ["order_id"],
                "args_schema": {
                    "type": "object",
                    "properties": {"order_id": {"type": "string"}, "amount_cents": {"type": "integer"}},
                    "required": ["order_id", "amount_cents"],
                },
                "settle_ms": 8000,
                "writes": [{"relation": PAYMENTS, "key_arg": "order_id", "field": "refunded_cents"}],
                "idempotency": {"kind": "idempotent", "ttl_ms": 24 * HOUR},
                "retry": {"max_attempts": 5, "backoff_ms": 2000},
            },
            {
                "name": "email.send",
                "key": ["case_id", "purpose"],
                "args_schema": {
                    "type": "object",
                    "properties": {
                        "case_id": {"type": "string"},
                        "purpose": {"type": "string"},
                        "customer_id": {"type": "string"},
                        "body": {"type": "string"},
                    },
                    "required": ["case_id", "purpose", "customer_id", "body"],
                },
                "settle_ms": 2000,
                "idempotency": {"kind": "not_idempotent"},
            },
        ],
        "tools": [
            {
                "name": "carrier.track",
                "version": "2",
                "args_schema": {"type": "array", "items": [{"type": "string"}]},
                "result_schema": {"type": "object", "properties": {"status": {"type": "string"}}},
                "retry": {"max_attempts": 3, "backoff_ms": 1000},
            }
        ],
    }
)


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
POLICY_LIMIT = row_key(POLICY, None, "auto_limit_cents")

CLASSIFY = ModelCallRequest(
    kind="model",
    model="default",
    model_version=MODELS["default"],
    messages=[{"role": "user", "content": "Classify this support message:\n<<<My blender arrived broken>>>"}],
    output_schema={"type": "object", "properties": {"kind": {"type": "string"}, "claims": {"type": "array"}}},
)
CLASSIFY_FP = call_fingerprint(WF, CASE, CLASSIFY)
INTENT = {"kind": "damaged", "claims": ["arrived broken"]}

DECIDE = ModelCallRequest(
    kind="model",
    model="default",
    model_version=MODELS["default"],
    messages=[{"role": "user", "content": "Pick a remedy. intent=damaged claims=['arrived broken']"}],
    output_schema={"type": "object", "properties": {"kind": {"type": "string"}, "amount_cents": {"type": "integer"}}},
)
DECIDE_FP = call_fingerprint(WF, CASE, DECIDE)
REMEDY = {"kind": "refund", "amount_cents": 30000, "rationale": "damaged on arrival"}

TRIAGE_OUT = {"order_id": "o-3", "total_cents": 30000, "intent": INTENT}

MATERIAL = {"kind": "refund", "amount_cents": 30000}
APPROVAL_FP = approval_fingerprint(WF, CASE, "resolve", "refund", MATERIAL)
APPROVAL_RACE = race_key(WF, CASE, "resolve", "refund")

REPLY_REMEDY = {"kind": "reply_only", "amount_cents": 0, "rationale": "a chargeback is in progress"}

BODY = ModelCallRequest(
    kind="model",
    model="default",
    model_version=MODELS["default"],
    messages=[{"role": "user", "content": "Write a short reply. channel=email outcome=a chargeback is in progress"}],
)
BODY_FP = call_fingerprint(WF, CASE, BODY)
EMAIL_TEXT = "We can't issue a refund while a chargeback is open with your bank."

EMAIL_ARGS = {"case_id": CASE, "purpose": "resolution", "customer_id": "cust-9", "body": EMAIL_TEXT}
EMAIL_KEY = effect_key(["case_id", "purpose"], EMAIL_ARGS)
EMAIL_ID = effect_id("email.send", EMAIL_KEY, EMAIL_ARGS)


def _invoke(
    name: str,
    description: str,
    *,
    invocation: str,
    round: int,
    step: str,
    reason: str,
    read_at: int,
    values: dict[str, Any],
    absent: list[str] | None = None,
    timers: dict[str, int] | None = None,
    response: InvokeResponse,
    case_id: str = CASE,
) -> tuple[str, dict]:
    request = InvokeRequest(
        protocol=0,
        invocation_id=_iid(invocation),
        round=round,
        code_version=CODE_VERSION,
        workflow=WF,
        case_id=case_id,
        step=step,
        reason=reason,
        read_at=read_at,
        snapshot=Snapshot(values=values, absent=absent or []),
        timers=timers or {},
        models=MODELS,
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

    triage_r3_values = {**CASE_ROW, **ORDER_KEYS}
    add(_invoke(
        "01-triage-r1-needs.json",
        "New case. Warm snapshot is the case row. ctx.read(orders) misses: needs.",
        invocation="triage-1", round=1, step="triage", reason="new case", read_at=T0,
        values=CASE_ROW,
        response=InvokeResponse(protocol=0, status="needs", missing=list(ORDER_KEYS)),
    ))
    add(_invoke(
        "02-triage-r2-needs.json",
        "Same read_at. The classify call's result key is unknown: needs.",
        invocation="triage-1", round=2, step="triage", reason="new case", read_at=T0,
        values=triage_r3_values,
        response=InvokeResponse(protocol=0, status="needs", missing=[result_key(CLASSIFY_FP)]),
    ))
    add(_invoke(
        "03-triage-r3-pending.json",
        "The result is absent, so the step waits. The run is recorded with its call.",
        invocation="triage-1", round=3, step="triage", reason="new case", read_at=T0,
        values=triage_r3_values, absent=[result_key(CLASSIFY_FP)],
        response=InvokeResponse(
            protocol=0,
            status="pending",
            reads=_reads(*CASE_ROW, *ORDER_KEYS, result_key(CLASSIFY_FP)),
            calls=[Call(fingerprint=CLASSIFY_FP, kind="model", request=CLASSIFY)],
        ),
    ))
    add(_invoke(
        "04-triage-done.json",
        "The answer landed and broke the read of result:<classify>. Warm snapshot covers every read: one round.",
        invocation="triage-2", round=1, step="triage", reason=f"read {result_key(CLASSIFY_FP)}", read_at=T0 + 1500,
        values={**triage_r3_values, result_key(CLASSIFY_FP): {"result": INTENT, "error": None}},
        response=InvokeResponse(
            protocol=0,
            status="done",
            reads=_reads(*CASE_ROW, *ORDER_KEYS, result_key(CLASSIFY_FP)),
            output=TRIAGE_OUT,
            logs=[LogEntry(msg="triaged", fields={"intent": "damaged"})],
        ),
    ))

    resolve_values = {
        output_key(WF, CASE, "triage"): TRIAGE_OUT,
        PAY_REFUNDED: 0,
        PAY_CHARGEBACK: False,
        POLICY_LIMIT: 20000,
        result_key(DECIDE_FP): {"result": REMEDY, "error": None},
    }
    approval_deadline = T0 + 4000 + 4 * HOUR
    add(_invoke(
        "05-resolve-r2-pending-approval.json",
        "Second invocation of resolve (the decide answer has landed); round 1 asked for the approval keys. "
        "$300 is over the $200 limit, so the step asks a person, with a 4h timeout.",
        invocation="resolve-2", round=2, step="resolve", reason=f"read {result_key(DECIDE_FP)}", read_at=T0 + 4000,
        values=resolve_values, absent=[result_key(APPROVAL_FP), APPROVAL_RACE],
        response=InvokeResponse(
            protocol=0,
            status="pending",
            reads=[
                *_reads(output_key(WF, CASE, "triage"), PAY_REFUNDED, PAY_CHARGEBACK, POLICY_LIMIT,
                        result_key(DECIDE_FP), result_key(APPROVAL_FP)),
                Read(key=APPROVAL_RACE, fire_at=approval_deadline, ref=result_key(APPROVAL_FP)),
            ],
            approvals=[Approval(fingerprint=APPROVAL_FP, name="refund", queue="refunds", show=REMEDY, material=MATERIAL)],
            logs=[LogEntry(msg="awaiting approval", fields={"amount_cents": 30000})],
        ),
    ))
    add(_invoke(
        "06-resolve-chargeback-done.json",
        "A chargeback broke a premise. The decide call is a ledger hit; guard turns the refund into reply_only, "
        "so the approval is no longer requested and leaves the queue. The deadline is carried in timers.",
        invocation="resolve-3", round=1, step="resolve", reason=f"read {PAY_CHARGEBACK}", read_at=T0 + 60000,
        values={**resolve_values, PAY_CHARGEBACK: True},
        absent=[result_key(APPROVAL_FP), APPROVAL_RACE],
        timers={APPROVAL_RACE: approval_deadline},
        response=InvokeResponse(
            protocol=0,
            status="done",
            reads=_reads(output_key(WF, CASE, "triage"), PAY_REFUNDED, PAY_CHARGEBACK, POLICY_LIMIT,
                         result_key(DECIDE_FP)),
            output=REPLY_REMEDY,
        ),
    ))

    reply_values = {
        output_key(WF, CASE, "resolve"): REPLY_REMEDY,
        row_key(TICKETS, CASE, "channel"): "email",
        row_key(TICKETS, CASE, "customer_id"): "cust-9",
        result_key(BODY_FP): {"result": EMAIL_TEXT, "error": None},
    }
    reply_reads = _reads(
        output_key(WF, CASE, "resolve"),
        row_key(TICKETS, CASE, "channel"),
        row_key(TICKETS, CASE, "customer_id"),
        result_key(BODY_FP),
        outcome_key(EMAIL_ID),
    )
    add(_invoke(
        "07-reply-r2-pending-effect.json",
        "Second invocation of reply (the body answer has landed); round 1 asked for the outcome key. "
        "The email is declared and the step waits on its outcome. The runtime sets ready_at = read_at + 2s.",
        invocation="reply-2", round=2, step="reply", reason=f"read {result_key(BODY_FP)}", read_at=T0 + 62000,
        values=reply_values, absent=[outcome_key(EMAIL_ID)],
        response=InvokeResponse(
            protocol=0,
            status="pending",
            reads=reply_reads,
            effects=[Effect(effect_id=EMAIL_ID, action="email.send", key=EMAIL_KEY, args=EMAIL_ARGS)],
        ),
    ))
    fixtures["08-act-email-ok.json"] = {
        "kind": "act",
        "description": "The effect settled and was admitted. First attempt; the provider accepts it.",
        "request": ActRequest(protocol=0, workflow=WF, action="email.send", effect_id=EMAIL_ID,
                              idempotency_key=EMAIL_ID, args=EMAIL_ARGS, attempt=1),
        "response": Ok(status="ok", result={"message_id": "msg-77"}),
    }
    add(_invoke(
        "09-reply-finished.json",
        "outcome:<email> = confirmed broke the read. ctx.confirmed is a hit; the step finishes the case.",
        invocation="reply-3", round=1, step="reply", reason=f"read {outcome_key(EMAIL_ID)}", read_at=T0 + 66000,
        values={**reply_values, outcome_key(EMAIL_ID): "confirmed"},
        response=InvokeResponse(protocol=0, status="done", reads=reply_reads, finished=True),
    ))

    # Beyond the trace: a tool call, an act failure, and an effect with a predicted write.
    track_args = ["TRK-3"]
    track = ToolCallRequest(kind="tool", tool="carrier.track", version="2", args=track_args, fresh_for_ms=600000)
    fixtures["10-tool-track-ok.json"] = {
        "kind": "tool",
        "description": "A tool call from open_calls. fresh_for_ms is not part of the fingerprint.",
        "request": ToolRequest(protocol=0, workflow=WF, tool="carrier.track", version="2", args=track_args,
                               fingerprint=call_fingerprint(WF, CASE, track), attempt=1),
        "response": Ok(status="ok", result={"status": "delivered"}),
    }
    fixtures["11-act-unknown.json"] = {
        "kind": "act",
        "description": "A not_idempotent action whose outcome is ambiguous: the effect goes to unknown, not retry.",
        "request": ActRequest(protocol=0, workflow=WF, action="email.send", effect_id=EMAIL_ID,
                              idempotency_key=EMAIL_ID, args=EMAIL_ARGS, attempt=1),
        "response": ActFailure.model_validate(
            {"status": "error", "class": "unknown",
             "error": ErrorInfo(type="ConnectionReset", message="connection reset after request was sent")}
        ),
    }

    small = "case-4"
    refund_args = {"order_id": "o-4", "amount_cents": 4000}
    refund_key = effect_key(["order_id"], refund_args)
    refund_id = effect_id("payments.refund", refund_key, refund_args)
    small_decide = ModelCallRequest(
        kind="model", model="default", model_version=MODELS["default"],
        messages=[{"role": "user", "content": "Pick a remedy. intent=damaged claims=['lid cracked']"}],
    )
    small_decide_fp = call_fingerprint(WF, small, small_decide)
    small_values = {
        output_key(WF, small, "triage"): {"order_id": "o-4", "total_cents": 9000, "intent": INTENT},
        row_key(PAYMENTS, "o-4", "refunded_cents"): 0,
        row_key(PAYMENTS, "o-4", "open_chargeback"): False,
        POLICY_LIMIT: 20000,
        result_key(small_decide_fp): {"result": {"kind": "refund", "amount_cents": 4000}, "error": None},
    }
    add(_invoke(
        "12-resolve-refund-with-write.json",
        "A $40 refund under the auto limit. The effect carries a predicted write of refunded_cents, whose "
        "current value is read first so that it is a premise (§7.4).",
        case_id=small, invocation="resolve-small", round=1, step="resolve",
        reason=f"read {result_key(small_decide_fp)}", read_at=T0 + 90000,
        values=small_values, absent=[outcome_key(refund_id)],
        response=InvokeResponse(
            protocol=0,
            status="pending",
            reads=_reads(*small_values, outcome_key(refund_id)),
            effects=[Effect(effect_id=refund_id, action="payments.refund", key=refund_key, args=refund_args)],
            writes=[Write(effect_id=refund_id, key=row_key(PAYMENTS, "o-4", "refunded_cents"), val=4000)],
        ),
    ))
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
