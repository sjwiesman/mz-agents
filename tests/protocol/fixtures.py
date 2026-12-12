"""Builds the golden protocol fixtures for the broken-blender trace.

Run `uv run python -m tests.protocol.fixtures` to regenerate tests/protocol/blender/.
`test_fixtures.py` fails if the files on disk differ from what this builds.

The manifest fixture is {"kind", "description", "manifest"}. Every other file is
{"kind", "description", "request", "response", "wire"}, where kind is one of invoke, observe, act and
refused. `request` and `response` show the content of one item as JSON, and `wire` holds the protobuf
messages that carry them (`Invoke` and `RoundResult`, `Observe` and `ObserveResult`, `Act` and
`ActResult`) in hex. A refused fixture's response is the ItemError the worker answers with.

An invoke fixture whose body reads keys its `Invoke` does not carry also has `fetches`: in order, the
`keys` of each `Fetch` the worker sends and the `values` and `absent` of the `Values` that answers it.
`wire.fetches` holds each pair as `Fetch` and `Values` messages. The response is the one the worker gives
after the last of them.
Fingerprints and effect IDs are computed with the real identity functions, so the fixtures double as
identity test vectors.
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
    Call,
    Effect,
    ErrorInfo,
    InvokeRequest,
    InvokeResponse,
    LogEntry,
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
    deadline_key,
    obligation_key,
    outcome_key,
    race_key,
    released_key,
    result_key,
    row_key,
)
from mz_workflows.protocol.v2 import codec, pb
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


# A fixed build: the digest of the test sources would change with every edit of a test.
MANIFEST = app.APP.manifest().model_copy(update={"build": "blender-fixtures"})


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
    reason: str,
    read_at: int,
    values: dict[str, Any],
    absent: list[str] | None = None,
    timers: dict[str, int] | None = None,
    fetched: list[list[str]] | None = None,
    response: InvokeResponse,
    case_id: str = CASE,
) -> tuple[str, dict]:
    """An invoke fixture. `values` and `absent` are every key the invocation ends up knowing. Each list of
    `fetched` names keys of them that one `Fetch` asks for, in order: the `Invoke` carries the others."""
    later = {k for keys in fetched or [] for k in keys}
    request = InvokeRequest(
        invocation_id=_iid(invocation),
        code_version=CODE_VERSION,
        workflow=WF,
        case_id=case_id,
        reason=reason,
        read_at=read_at,
        snapshot=Snapshot(
            values={k: v for k, v in values.items() if k not in later},
            absent=[k for k in absent or [] if k not in later],
        ),
        timers=timers or {},
    )
    fixture: dict[str, Any] = {"kind": "invoke", "description": description, "request": request}
    if fetched:
        fixture["fetches"] = [
            {
                "keys": keys,
                "values": {k: values[k] for k in keys if k in values},
                "absent": [k for k in keys if k not in values],
            }
            for keys in fetched
        ]
    fixture["response"] = response
    return name, fixture


def _reads(*keys: str) -> list[Read]:
    return [Read(key=k) for k in keys]


def build() -> dict[str, dict]:
    fixtures: dict[str, dict] = {
        "00-manifest.json": {
            "kind": "manifest",
            "description": "The manifest a worker's Hello carries and `mz-workflows deploy` records.",
            "manifest": MANIFEST,
        },
    }

    def add(item: tuple[str, dict]) -> None:
        fixtures[item[0]] = item[1]

    first = {**CASE_ROW, **ORDER_KEYS}
    triage = InvokeResponse(
        status="pending",
        reads=_reads(*CASE_ROW, *ORDER_KEYS, result_key(CLASSIFY_FP)),
        calls=[Call(fingerprint=CLASSIFY_FP, kind="observe", request=CLASSIFY)],
        suspended_on=[result_key(CLASSIFY_FP)],
    )
    add(
        _invoke(
            "01-run1-pending.json",
            "New case. The Invoke carries the case row, the body's input. The read of the order row misses, so "
            "the worker fetches it and runs the body again. The classify call's result key misses next, and is "
            "absent at the same read_at: the body waits. The run is recorded with its call.",
            invocation="run-1",
            reason="new case",
            read_at=T0,
            values=first,
            absent=[result_key(CLASSIFY_FP)],
            fetched=[list(ORDER_KEYS), [result_key(CLASSIFY_FP)]],
            response=triage,
        )
    )
    add(
        _invoke(
            "02-run1-pending-warm.json",
            "The same invocation when the Invoke carries every key the body reads: no Fetch, and the same answer.",
            invocation="run-1",
            reason="new case",
            read_at=T0,
            values=first,
            absent=[result_key(CLASSIFY_FP)],
            response=triage,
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
            "03-run2-pending.json",
            "The classify answer landed and broke the read of result:<classify>. The body re-runs from the top: the "
            "answer is a ledger hit. The Invoke carries the keys run 1 read. The worker fetches the payment state "
            "and the policy, then the decide call's result, which is absent.",
            invocation="run-2",
            reason=f"read {result_key(CLASSIFY_FP)}",
            read_at=T0 + 1500,
            values=classified,
            absent=[result_key(DECIDE_FP)],
            fetched=[[PAY_REFUNDED, PAY_CHARGEBACK], [POLICY_LIMIT], [result_key(DECIDE_FP)]],
            response=InvokeResponse(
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
            "04-run3-pending-approval.json",
            "The decide answer landed. $300 is over the $200 limit, so the body asks a person, with a 4h timeout: "
            "it reads only the race key, whose ref is the answer. No run reached the race before, so the worker "
            "fetches its recorded deadline and the race key in one fetch. Both are absent.",
            invocation="run-3",
            reason=f"read {result_key(DECIDE_FP)}",
            read_at=T0 + 4000,
            values=decided,
            absent=[APPROVAL_RACE, deadline_key(APPROVAL_RACE)],
            fetched=[[deadline_key(APPROVAL_RACE), APPROVAL_RACE]],
            response=InvokeResponse(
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
            "05-run4-pending-reply.json",
            "A chargeback broke a premise. The decide call is a ledger hit; guard turns the refund into reply_only, "
            "so the approval is no longer requested and leaves the queue. The deadline is carried in timers. The "
            "worker fetches the reply call's result, which is absent.",
            invocation="run-4",
            reason=f"read {PAY_CHARGEBACK}",
            read_at=T0 + 60000,
            values=chargeback,
            absent=[APPROVAL_RACE, result_key(BODY_FP)],
            fetched=[[result_key(BODY_FP)]],
            timers={APPROVAL_RACE: approval_deadline},
            response=InvokeResponse(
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
            "06-run5-pending-effect.json",
            "The reply answer landed. The email is committed, under an ID scoped to the case and its business key, "
            "and the body waits on its outcome. The worker fetches the effect's keys, which are absent. ctx.commit "
            "reads the released: key of the issue it names, not its outcome. The runtime sets ready_at = read_at + 2s.",
            invocation="run-5",
            reason=f"read {result_key(BODY_FP)}",
            read_at=T0 + 62000,
            values=replied,
            absent=[obligation_key(EMAIL_OBL), released_key(EMAIL_ID), outcome_key(EMAIL_ID)],
            fetched=[[obligation_key(EMAIL_OBL), released_key(EMAIL_ID), outcome_key(EMAIL_ID)]],
            response=InvokeResponse(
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
    fixtures["07-act-email-ok.json"] = {
        "kind": "act",
        "description": "The effect settled and was admitted. First attempt; the provider accepts it.",
        "request": ActRequest(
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
            "08-run6-done.json",
            "outcome:<email> = confirmed broke the read. The awaited email is a hit, carrying the action's result; "
            "the body returns ctx.end(remedy), which finishes the case. The email is still emitted: a run that stops "
            "emitting an unsent commit withdraws it.",
            invocation="run-6",
            reason=f"read {outcome_key(EMAIL_ID)}",
            read_at=T0 + 66000,
            values={
                **replied,
                outcome_key(EMAIL_ID): {"state": "confirmed", "result": {"message_id": "msg-77"}, "error": None},
            },
            absent=[obligation_key(EMAIL_OBL), released_key(EMAIL_ID)],
            response=InvokeResponse(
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
    fixtures["09-observable-track-ok.json"] = {
        "kind": "observe",
        "description": "An observation from open_calls. expire_after_ms is not part of the fingerprint.",
        "request": ObserveRequest(
            workflow=WF,
            observable="carrier.track",
            version="2",
            args=track_args,
            fingerprint=call_fingerprint(WF, CASE, track),
            attempt=1,
        ),
        "response": Ok(status="ok", result={"status": "delivered"}),
    }
    fixtures["10-act-unknown.json"] = {
        "kind": "act",
        "description": "A not_idempotent action whose outcome is ambiguous: the effect goes to unknown, not retry.",
        "request": ActRequest(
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
            "11-refund-pending-effect.json",
            "A $40 refund under the auto limit, committed as an effect the body awaits.",
            case_id=small,
            invocation="run-small",
            reason=f"read {result_key(small_decide_fp)}",
            read_at=T0 + 90000,
            values=small_values,
            absent=[obligation_key(refund_obl), released_key(refund_id), outcome_key(refund_id)],
            response=InvokeResponse(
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

    warm = fixtures["02-run1-pending-warm.json"]
    fixtures["12-invoke-code-version.json"] = {
        "kind": "refused",
        "description": "An Invoke that names a code version this worker does not serve. The worker answers "
        "with an ItemError and runs nothing.",
        "request": warm["request"].model_copy(update={"case_id": "case-7", "code_version": "v0"}),
        "response": {"error": {"type": "code_version", "message": f"this app serves {CODE_VERSION!r}, not 'v0'"}},
    }
    bad = ObserveCall(kind="observe", observable="carrier.track", version="2", args=["TRK-3", "extra"])
    fixtures["13-observable-permanent.json"] = {
        "kind": "observe",
        "description": "Two arguments to an observable that takes one: a permanent failure of that call.",
        "request": ObserveRequest(
            workflow=WF,
            observable="carrier.track",
            version="2",
            args=bad.args,
            fingerprint=call_fingerprint(WF, CASE, bad),
            attempt=1,
        ),
        "response": ObserveFailure.model_validate(
            {
                "status": "error",
                "class": "permanent",
                "error": ErrorInfo(type="UsageError", message="carrier.track takes 1 arguments, not 2"),
            }
        ),
    }
    for fixture in fixtures.values():
        if fixture["kind"] != "manifest":
            fixture["wire"] = _wire(fixture)
    return fixtures


def _wire(fixture: dict) -> dict[str, Any]:
    """The request and response of `fixture` as the protobuf messages that carry them, in hex."""
    kind, req, res = fixture["kind"], fixture["request"], fixture["response"]
    fetches = [
        {
            "fetch": pb.Fetch(keys=f["keys"]).SerializeToString(deterministic=True).hex(),
            "values": _values(req.read_at, f).SerializeToString(deterministic=True).hex(),
        }
        for f in fixture.get("fetches", [])
    ]
    if kind in ("invoke", "refused"):
        sent: Any = codec.sent_invoke(req).message()
        if kind == "invoke":
            answer: Any = codec.round_result(res)
        else:
            error = pb.ItemError(type=pb.ItemError.CODE_VERSION, message=res["error"]["message"])
            answer = pb.RoundResult(error=error)
    elif kind == "observe":
        sent, answer = codec.observe_message(req, code_version=CODE_VERSION), codec.observe_result(res)
    else:
        sent, answer = codec.act_message(req, code_version=CODE_VERSION), codec.act_result(res)
    wire: dict[str, Any] = {"request": sent.SerializeToString(deterministic=True).hex()}
    if fetches:
        wire["fetches"] = fetches
    wire["response"] = answer.SerializeToString(deterministic=True).hex()
    return wire


def _values(read_at: int, fetch: dict) -> pb.Values:
    """The one `Values` that answers `fetch`."""
    present = {k: codec.dumps(v).decode("utf-8") for k, v in fetch["values"].items()}
    (message,) = codec.values_messages(read_at, present, fetch["absent"], 1 << 20)
    return message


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
