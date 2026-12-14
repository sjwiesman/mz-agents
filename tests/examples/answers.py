"""Substitute answers at the provider boundary. Every tool still runs on the real worker."""

from mz_workflows.agents import Call, Final, Reply, Request


def call(tool, **args):
    return Reply(answer=Call(tool=tool, arguments=args))


def finish(**output):
    return Reply(answer=Final(output=output))


async def shipping(req: Request):
    if not req.history:
        return call("lookup")
    status = req.history[0].result
    assert isinstance(status, dict)
    assert not req.tools
    return finish(text=f"Your shipment is {status['status']}.")


async def support(req: Request):
    if req.prompt in ("current", "overdue"):
        return finish(urgent=req.prompt == "overdue")
    if req.turn <= 2:
        return call(("balance", "region")[req.turn - 1])
    urgent = any(item.result == {"urgent": True} for item in req.history)
    if req.turn == 3 and urgent:
        return call("review", reason="urgent")
    return finish(review=urgent)


async def editor(req: Request):
    # Even identical words require separate review for a new source revision.
    return finish(title="Museum announces opening date")


async def booking(req: Request):
    if not req.history:
        return call("hold_bundle")
    assert not req.tools
    return finish(recommendation="review" if req.history[-1].result == {"complete": False} else "ready")


async def catalog(req: Request):
    if not req.history:
        return call("lookup", slug="featured")
    assert len(req.history) == 1
    entry = req.history[0].result
    assert isinstance(entry, dict)
    if entry["kind"] == "link":
        return call("lookup", slug=entry["content"])
    assert not req.tools
    return finish(room=entry["content"])


async def mailbox(req: Request):
    import json

    prompt = json.loads(req.prompt)
    if prompt["previous_reply"]:
        assert prompt["previous_reply"] == "CEDAR-27"
        return finish(text="You said CEDAR-27")
    return finish(text="LILAC-53" if "LILAC-53" in req.prompt else "CEDAR-27")
