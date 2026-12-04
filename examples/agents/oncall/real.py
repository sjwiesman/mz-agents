"""On-call triage against a real model: what must hold whatever the model decides.

    MZ_WORKFLOWS_MODEL=openai:auto OPENAI_API_KEY=... uv run python -m examples.real_models oncall

The scripted demo asserts each turn. A real model may skip a tool, read the change calendar or not,
and pick its own severity, so this checks what the entries and the engine guarantee: a failed or
timed-out tool does not fail the run, a permanent failure is not retried, a flaky one is, an
unchanged refresh asks no model, the page's alert and team are the case's, a new severity edits the
page in place, and a page the model stops asking for, or whose alert stops firing, is resolved.
It runs at real time: the status page's timeout is 5 seconds and the error rate refreshes every 15.
"""

from __future__ import annotations

import asyncio
from typing import Any


async def story(rt: Any) -> None:
    from examples.agents.oncall import app, demo as d
    from examples.harness import running_demo

    d.reset()
    async with running_demo("real_oncall", app.ENDPOINT, d.SETUP, quiet=True) as demo:
        try:
            await _story(rt, app, d, demo)
        finally:
            assert app.VENDOR is not None
            app.VENDOR.set()  # Let a hanging status page return, so the runtime stops cleanly.


async def _story(rt: Any, app: Any, d: Any, demo: Any) -> None:
    demo.sql(d.CHANGE)

    def turns() -> int:
        return len(app.PROMPTS)

    print("\n1. checkout fails 6% of requests. The deploy tracker cannot help; the status page hangs", flush=True)
    demo.sql(d.CHECKOUT)
    a = await rt.drive(demo, lambda: d.assessment(demo, "A-1"), what="A-1's assessment")
    await rt.quiet(turns, idle=8)
    rt.said(app.PROMPTS)
    print(f"      assessment: {a}", flush=True)
    print(f"      pages: {app.PAGES}; observable bodies run: {dict(app.RAN)}", flush=True)
    rt.check(demo.client.describe("oncall_triage", "A-1").status == "live", "the case is live, not failed")
    rt.check(app.RAN["recent_deploys"] <= 1, "the permanent failure was not retried")
    rt.check(app.RAN["cloud_status"] <= 1, "the hanging status page was called at most once")
    told = [b for r in app.PROMPTS for m in r["messages"] if isinstance(m["content"], list) for b in m["content"]]
    deploys = [b["content"] for b in told if b.get("type") == "tool_result" and "legacy pipeline" in b["content"]]
    if app.RAN["recent_deploys"]:
        rt.check(deploys, "the model was told why the deploy tracker failed (show_errors=True)")
    rt.check("degraded networking" not in str(app.PROMPTS), "the status page's answer never reached the model")
    rt.check(
        all((p["alert_id"], p["team"]) == ("A-1", "payments-oncall") for p in app.SENT),
        f"every page is for this alert and its team ({app.SENT})",
    )

    print("\n2. Two refreshes of the error rate, unchanged; the status page answers late", flush=True)
    mark, ran = turns(), app.RAN["error_rate"]
    assert app.VENDOR is not None
    app.VENDOR.set()
    await rt.drive(demo, lambda: app.RAN["error_rate"] >= ran + 2, what="two more fetches of the error rate")
    await asyncio.sleep(3)
    rt.check(turns() == mark, f"no model was asked ({app.RAN['error_rate'] - ran} fetches)")
    rt.check("degraded networking" not in str(app.PROMPTS), "the late answer was not shown: the timeout stands")

    print("\n3. checkout fails 35% of requests", flush=True)
    mark, paged = turns(), "A-1" in app.PAGES
    app.ERROR_RATE["checkout"] = 35.0
    await rt.drive(demo, lambda: turns() > mark, what="the model to be asked again")
    await rt.quiet(turns)
    await rt.drive(demo, lambda: d.assessment(demo, "A-1"), what="A-1's assessment")
    await asyncio.sleep(3)
    rt.said(app.PROMPTS, mark)
    print(f"      assessment: {d.assessment(demo, 'A-1')}; paging calls: {app.LOG}", flush=True)
    rt.check(turns() > mark, f"a refreshed answer that differs asked the model again ({turns() - mark} turns)")
    if paged and "A-1" in app.PAGES:
        rt.check("resolve A-1" not in app.LOG, "a new severity edited the page in place: never resolved and re-sent")
    rt.check(sum(1 for line in app.LOG if line.startswith("page A-1")) <= 1, "A-1 was paged at most once")

    print("\n4. checkout recovers: 0.3% of requests fail, though the alert still fires", flush=True)
    mark = turns()
    app.ERROR_RATE["checkout"] = 0.3
    await rt.drive(demo, lambda: turns() > mark, what="the model to be asked again")
    await rt.quiet(turns)
    a = await rt.drive(demo, lambda: d.assessment(demo, "A-1"), what="A-1's assessment")
    await asyncio.sleep(3)
    rt.said(app.PROMPTS, mark)
    print(f"      assessment: {a}; paging calls: {app.LOG}", flush=True)
    if a["severity"] == "none" and not any(n == "page_oncall" for n in _calls(app.PROMPTS[mark:])):
        await rt.drive(demo, lambda: "A-1" not in app.PAGES, what="the page to be resolved")
        rt.check("A-1" not in app.PAGES, "the model stopped paging and the engine resolved the page")
    else:
        print(f"      the model still judged it {a['severity']}: no resolution to check", flush=True)

    print("\n5. payments fails 9% of requests. The deploy tracker drops its first connection", flush=True)
    mark, ran = turns(), app.RAN["recent_deploys"]
    demo.sql(d.PAYMENTS)
    a = await rt.drive(demo, lambda: d.assessment(demo, "A-2"), what="A-2's assessment")
    await rt.quiet(turns, idle=8)
    rt.said(app.PROMPTS, mark)
    print(f"      assessment: {a}; pages: {app.PAGES}", flush=True)
    if app.RAN["recent_deploys"] > ran:
        rt.check(app.RAN["recent_deploys"] - ran == 2, "the dropped connection was retried once by retry=")
        rt.check("connection reset" not in str(app.PROMPTS[mark:]), "the model never saw the dropped connection")
    rt.check(
        all(p["team"] == "payments-oncall" for p in app.SENT if p["alert_id"] == "A-2"), "A-2's page is for its team"
    )

    print("\n6. A-2 stops firing", flush=True)
    mark = turns()
    demo.sql("DELETE FROM ops.alerts WHERE alert_id = 'A-2'")
    await rt.drive(demo, lambda: "A-2" not in app.PAGES, what="A-2's page to be resolved")
    await asyncio.sleep(3)
    rt.check("A-2" not in app.PAGES and turns() == mark, "its page was resolved and no model was asked")
    print(f"   model turns: {turns()}; observable bodies run: {dict(app.RAN)}; paging calls: {app.LOG}", flush=True)


def _calls(prompts: list[dict]) -> list[str]:
    """The names of the tools a real model called in the answers recorded with `prompts`."""
    return [b["name"] for r in prompts for b in r.get("answer", {}).get("content", []) if b.get("type") == "tool_use"]
