"""Synthetic model answers. Every SQL projection, lookup and action runs on the real engine."""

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


async def consent(req: Request):
    record = json.loads(req.prompt)
    if "reason" in record:
        assert set(record) == {"reason"}
        if "cost" in record["reason"]:
            return finish(category="price")
        return finish(category="low_usage")
    assert set(record) == {"plan", "notes"}
    assert "SSO" in record["notes"]
    return finish(angle="adoption", note="Offer SSO setup help and identify a new champion before the annual quote.")


async def support(req: Request):
    record = json.loads(req.prompt)
    assert set(record) == {"today", "current", "message"}
    assert record["today"].startswith("2026-12-14")
    if "Thursday" in record["message"]:
        return finish(remedy="replacement", needed_by="2026-12-17")
    if "tomorrow" in record["message"]:
        return finish(remedy="replacement", needed_by="2026-12-15")
    if "refund" in record["message"]:
        return finish(remedy="refund", needed_by=None)
    return finish(**record["current"])
