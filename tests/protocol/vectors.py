"""Builds docs/conformance/vectors.json: language-neutral test vectors for the
protocol's encodings and identities (protocol §3.4, §6, §7).

    uv run python -m tests.protocol.vectors

Inputs are written here by hand. Expected outputs are computed by this
implementation once and committed. test_vectors.py checks the implementation
against the committed file, never against a fresh build, so any change to an
identity fails the suite. An SDK in another language passes when it reproduces
every vector.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from mz_workflows.protocol.canonical import canonical, identity_hash
from mz_workflows.protocol.identity import (
    approval_fingerprint,
    call_fingerprint,
    each_chain,
    each_seed,
    effect_id,
    effect_key,
    step_args_hash,
)
from mz_workflows.protocol.keys import (
    after_key,
    checkpoint_key,
    child_result_key,
    decision_key,
    event_count_key,
    event_page_key,
    input_key,
    object_key,
    outcome_key,
    race_key,
    result_key,
    row_key,
    sealed_key,
    standing_key,
    undoable_key,
    version_key,
)
from mz_workflows.protocol.models import ObserveCall
from mz_workflows.protocol.objects import encode, object_id

OUT = Path(__file__).resolve().parents[2] / "docs" / "conformance" / "vectors.json"
FP = "0123456789abcdef0123456789abcdef"

# Canonical JSON (RFC 8785). Numbers are IEEE doubles; floats are given as their
# shortest round-trip repr. Integers must be within 2**53.
CANONICAL = [
    None,
    True,
    False,
    0,
    -1,
    9007199254740991,
    "",
    'a"b\\c\n\u0001\u007f€',
    "\U0001f600",
    0.0,
    -0.0,
    1.0,
    4.5,
    0.002,
    0.000001,
    1e-7,
    1.5e-7,
    333333333.3333333,
    1e21,
    1e23,
    1e30,
    123456789012345680000.0,
    -5e-324,
    1.7976931348623157e308,
    2**53,
    -1152921504606847000,
    2**53 + 1,  # integers of any size are exact
    2**60,
    10**21,
    [],
    {},
    [1, [2, [3]]],
    {"b": 1, "a": 2, "aa": 3, "A": 4},
    {"דּ": 1, "\U0001f600": 2},  # UTF-16 code unit order
    {"nested": {"z": [True, None], "y": {"x": 1.5}}},
]

# Values with no canonical form: an implementation must refuse them.
NOT_CANONICAL = [
    {"description": "NaN", "json": "NaN"},
    {"description": "Infinity", "json": "Infinity"},
]

# Values and their exact object encodings (protocol.objects), as hex, with their object IDs.
OBJECTS: list[Any] = [None, True, 0, -7, 2**64, 1.5, "é", [1, "a"], {"b": 1, "a": [None]}]

HASH = [
    ("call", {}),
    ("effect", {}),
    ("approval", {"material": None}),
    ("call", {"workflow": "w", "case": "c", "request": {"kind": "observe"}}),
]

SCOPE = "step:choose:9f86d081884c7d65"  # A step of the case, as a body's ctx.step names it.

OBSERVE_CALLS = [
    ("order_exception", "case-3", "carrier.track", "2", ["TRK-3"], None),
    ("order_exception", "case-3", "carrier.track", "2", ["TRK-3"], 600000),  # expire_after is not identity
    ("order_exception", "case-3", "carrier.track", "3", ["TRK-3"], None),
    ("rebooking", "case-7", "carrier.quote", "1", ["C-7", "S-3"], None),
    ("order_exception", "case-4", "carrier.track", "2", ["TRK-3"], None),
    ("order_exception", "case-3", "carrier.track", "2", ["TRK-3"], None, SCOPE),
    ("order_exception", "case-3", "carrier.track", "2", ["TRK-3"], None, f"each:turns:0/{SCOPE}"),
    ("assistant", "conv/1", "llm.answer", "1", [{"role": "user", "content": "Hi"}, "vote-1"], None),
]

APPROVALS = [
    ("order_exception", "case-3", "refund", {"kind": "refund", "amount_cents": 30000}),
    ("order_exception", "case-3", "refund", {"amount_cents": 30000, "kind": "refund"}),  # same
    ("order_exception", "case-3", "refund", {"kind": "refund", "amount_cents": 30001}),
    ("order_exception", "case-3", "reship", {"kind": "refund", "amount_cents": 30000}),
    ("w", "c", "n", None),
    ("order_exception", "case-3", "refund", {"kind": "refund", "amount_cents": 30000}, SCOPE),
]

# ctx.each chains: the seed from (body input, init), then one link per item.
EACH_CHAINS = [
    ({"customer_id": "k-1"}, [], ["hi", {"text": "where is o-3?"}]),
    (None, 0, ["a"]),
]

STEP_ARGS = [
    [],
    [{"order_id": "o-3", "body": "My blender arrived broken"}],
    [1, "two", None],
]

EFFECTS = [
    ("payments.refund", ["order_id"], {"order_id": "o-3", "amount_cents": 30000}, 0, None),
    ("payments.refund", ["order_id"], {"amount_cents": 30000, "order_id": "o-3"}, 0, None),  # same
    ("payments.refund", ["order_id"], {"order_id": "o-3", "amount_cents": 30000}, 1, None),  # superseding issue
    (
        "email.send",
        ["case_id", "purpose"],
        {"case_id": "case-3", "purpose": "resolution", "customer_id": "k", "body": "Hello"},
        0,
        None,
    ),
    ("ledger.post", ["account", "day"], {"account": 42, "day": "2026-11-05", "amount": 1.25, "memo": None}, 0, None),
    ("payments.reverse", ["order_id"], {"order_id": "o-3"}, 0, FP),  # compensates the effect FP
]

KEYS = [
    ("row", ["support.orders", "o-3", "total_cents"]),
    ("row", ["support.refund_policy", "default", "auto_limit_cents"]),
    ("row", ["support.orders", "o/3|x%y", "total_cents"]),
    ("input", ["fraud_review", "cust-7"]),
    ("input", ["confirm:bank.pay", FP]),
    ("result", [FP]),
    ("child_result", ["fraud_review", "cust-7"]),
    ("after", ["order_exception", "case-3", "follow_up"]),
    ("race", ["order_exception", "case-3", f"confirm:{FP}"]),
    ("outcome", [FP]),
    ("decision", [FP]),
    ("event_count", ["assistant", "conv-1", "message"]),
    ("version", ["order_exception", "case-3"]),
    ("undoable", ["trip", "t-1"]),
    ("standing", ["invoice_review", "INV-2"]),
    ("sealed", ["order_exception", "case-3", SCOPE]),
    ("sealed", ["assistant", "conv-1", f"each:turns~1:4/step:look:{'o%2F3'}"]),
    ("checkpoint", ["s6_statement", "cust-1:2026-10", "loop:pages"]),
    ("event_page", ["assistant", "conv-1", "message", "12"]),
    ("object", ["0" * 63 + "a"]),
]
BUILDERS: dict[str, Callable[..., str]] = {
    "row": row_key,
    "input": input_key,
    "result": result_key,
    "child_result": child_result_key,
    "after": after_key,
    "race": race_key,
    "outcome": outcome_key,
    "decision": decision_key,
    "event_count": event_count_key,
    "version": version_key,
    "undoable": undoable_key,
    "standing": standing_key,
    "sealed": sealed_key,
    "checkpoint": checkpoint_key,
    "event_page": event_page_key,
    "object": object_key,
}

INVALID_KEYS = [
    "",
    "row:",
    "row:a/b",
    "row:a//c",
    "row:a/b/c/d",
    "row:a/b|c/d",
    "row:a/%zz/c",
    "row:a/%2f/c",
    "ROW:a/b/c",
    "nope:a",
    "result:",
    "result:XYZ",
    f"result:{FP.upper()}",
    f"result:{FP}0",
    "output:w/c",
    "after:w/c/",
    "after:w/c/s/n",
    "result:case:w",
    "before:w/c/n",
    "orphans:w/c",
    "sealed:w/c",
    "sealed:w/c/step:a/b",
    "checkpoint:w/c",
    "event_page:w/c/n",
    "event_page:w/c/n/x",
    "events:w/c/n",
    "object:abc",
    "object:" + "A" * 64,
]

# SQL ::text renderings of key column values, the row-id component of a row key.
ROW_ID_TEXT = [
    {"json": True, "text": "true"},
    {"json": False, "text": "false"},
    {"json": 42, "text": "42"},
    {"json": -7, "text": "-7"},
    {"json": "o-3", "text": "o-3"},
]


def _chains(seed: str, items: list[Any]) -> list[str]:
    out, chain = [], seed
    for item in items:
        chain = each_chain(chain, item)
        out.append(chain)
    return out


def build() -> dict[str, Any]:
    return {
        "description": "Test vectors for the mz-workflows runtime <-> SDK protocol, version 2. See docs/protocol.md "
        "(canonical JSON and H, keys, identities) and docs/keys.abnf.",
        "protocol": 2,
        "canonical_json": [{"value": v, "canonical": canonical(v)} for v in CANONICAL],
        "not_canonical": NOT_CANONICAL,
        "object_encoding": [{"value": v, "encoding": encode(v).hex(), "oid": object_id(v)} for v in OBJECTS],
        "identity_hash": [{"tag": t, "doc": d, "hash": identity_hash(t, d)} for t, d in HASH],
        "observe_call_fingerprint": [
            {
                "workflow": w,
                "case": c,
                "scope": (scope := rest[0] if rest else None),
                "request": (
                    req := ObserveCall(kind="observe", observable=t, version=v, args=a, expire_after_ms=f)
                ).model_dump(mode="json"),
                "fingerprint": call_fingerprint(w, c, req, scope),
            }
            for w, c, t, v, a, f, *rest in OBSERVE_CALLS
        ],
        "step_args_hash": [{"args": a, "hash": step_args_hash(a)} for a in STEP_ARGS],
        "each_chain": [
            {
                "input": i,
                "init": init,
                "items": items,
                "seed": (seed := each_seed(i, init)),
                "chains": _chains(seed, items),
            }
            for i, init, items in EACH_CHAINS
        ],
        "approval_fingerprint": [
            {
                "workflow": w,
                "case": c,
                "name": n,
                "material": m,
                "scope": (scope := rest[0] if rest else None),
                "fingerprint": approval_fingerprint(w, c, n, m, scope),
            }
            for w, c, n, m, *rest in APPROVALS
        ],
        "effect": [
            {
                "action": a,
                "key_fields": k,
                "args": args,
                "issue": i,
                "compensates": comp,
                "key": (key := effect_key(k, args, comp)),
                "effect_id": effect_id(a, key, args, i),
            }
            for a, k, args, i, comp in EFFECTS
        ],
        "keys": [{"kind": kind, "components": comps, "key": BUILDERS[kind](*comps)} for kind, comps in KEYS],
        "invalid_keys": INVALID_KEYS,
        "row_id_text": ROW_ID_TEXT,
    }


def render() -> str:
    return json.dumps(build(), indent=2, ensure_ascii=False) + "\n"


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(render())
    print(f"wrote {OUT}")
