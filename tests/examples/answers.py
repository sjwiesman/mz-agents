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


async def support(req: Request, *, checks=("balance", "region")):
    if req.output["title"] == "Finding":
        return finish(urgent="overdue" in req.prompt)
    used = {item.call.tool for item in req.history}
    for tool in checks:
        if tool not in used:
            assert tool in req.tools
            return call(tool)
    urgent = any(item.result == {"urgent": True} for item in req.history)
    return finish(needs_review=urgent, summary="Service incident" if urgent else "No issues found")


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
    if "project code" in req.prompt:
        assert "CEDAR-27" in req.prompt
        return finish(text="You said CEDAR-27")
    return finish(text="LILAC-53 planning" if "LILAC-53" in req.prompt else "CEDAR-27 kickoff")
