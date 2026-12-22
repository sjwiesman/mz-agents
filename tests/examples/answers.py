"""Synthetic model answers. Every SQL projection, lookup and action runs on the real engine."""

import asyncio
import json

from mz_workflows.agents import Call, Final, Reply, Request


def finish(**output):
    return Reply(answer=Final(output=output))


async def freight(req: Request):
    terms = json.loads(req.prompt)
    assert set(terms) == {"shipping_instructions", "carrier_service"}
    assert "cross-dock" in terms["carrier_service"]
    if "seal" in terms["shipping_instructions"]:
        return finish(disposition="conflict", reason="Transfer breaks the original seal")
    return finish(disposition="compatible", reason="Pallet transfer allowed")


async def cash_application(req: Request):
    record = json.loads(req.prompt)
    assert set(record) == {"memo"}
    assert "INV-489 deferred" in record["memo"]
    return finish(documents=["INV-481", "INV-482", "CR-19"], ambiguous=False)


async def quality(req: Request):
    record = json.loads(req.prompt)
    if "report" in record:
        assert set(record) == {"report"}
        if "liner" in record["report"]:
            return finish(component="liner", symptom="peeling")
        return finish(component="ink", symptom="rubs off")
    assert set(record) == {"component", "symptom"}
    if not req.history:
        return Reply(answer=Call(tool="lab_evidence", arguments={}))
    assert not req.tools
    evidence = req.history[0].result
    assert isinstance(evidence, dict)
    if evidence["signed_findings"]:
        return finish(team="supplier_quality", rationale="Defect confirmed on incoming stock")
    return finish(team="inspection", rationale="No signed findings")


async def fraud_ring(req: Request):
    if req.scope == "matcher":
        evidence = json.loads(req.prompt)
        assert set(evidence) == {"first_statement", "second_statement", "shared"}
        if "???" in evidence["shared"]:
            return finish(related="perhaps")
        private = "one owner" in evidence["shared"]
        return finish(related=private, reason="Shared private contact" if private else "No private contact")
    assert req.scope == "profiler"
    ring = json.loads(req.prompt)
    assert set(ring) == {"claims", "total_cents"}
    if not req.history:
        return Reply(answer=Call(tool="statement", arguments={"claim": ring["claims"][0]}))
    row = req.history[0].result
    assert isinstance(row, dict) and "Rear-ended" in str(row["statement"])
    return finish(pattern="staged_collision")


async def drug_safety(req: Request):
    text = json.loads(req.prompt)["narrative"].lower()
    if "illegible" in text:
        return finish(event="unknown")
    if "enhancement" in text:
        await asyncio.sleep(8)
        return finish(serious=True, unexpected=True, related=True, event="cardiac_arrest")
    event = "anaphylaxis" if "anaphylaxis" in text else "liver_failure"
    return finish(serious=True, unexpected=True, related="viral hepatitis" not in text, event=event)


async def storm(req: Request):
    assert set(json.loads(req.prompt)) == {"note"}
    note = req.prompt
    if "???" in note:
        return finish(max_connections=-1, overnight_ok="maybe")
    return finish(max_connections=0 if "wheelchair" in note else 1, overnight_ok=False)
