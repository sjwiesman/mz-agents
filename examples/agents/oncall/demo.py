"""On-call triage on `mz_workflows.agents`, played by a real model: three slow, flaky services asked
for an alert, an error rate refreshed with no change, then climbing, then recovering, a flaky deploy
tracker, and an alert that stops firing.

A real model may skip a tool, read the change calendar or not, and pick its own severity, so this
checks what the entries and the engine guarantee whatever it decides: a failed or timed-out tool does
not fail the run, a permanent failure is not retried and a flaky one is, an answer past the timeout is
never shown, an unchanged refresh asks no model, the page's alert and team are the case's, a new
severity edits the page in place, and a page the model stops asking for, or whose alert stops firing,
is resolved. It runs at real time: the status page's timeout is 5 seconds and the error rate refreshes
every 15.

    MZ_WORKFLOWS_MODEL=anthropic:<model> ANTHROPIC_API_KEY=... uv run python -m examples.agents.oncall.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents import story
from examples.agents.oncall import app
from examples.harness import Demo, main, running_demo

SETUP = """
CREATE SCHEMA ops;
CREATE TABLE ops.alerts (alert_id text, service text, region text, signal text, team text);
CREATE VIEW ops.firing_alerts AS SELECT alert_id, service, region, signal, team FROM ops.alerts;
CREATE TABLE ops.changes (service text, summary text, at text);
CREATE VIEW ops.last_change AS
    SELECT DISTINCT ON (service) service, summary, at FROM ops.changes ORDER BY service, at DESC;
"""


def assessment(demo: Demo, alert: str) -> dict | None:
    return demo.client.outcome("oncall_triage", alert)


def turns() -> int:
    return len(app.PROMPTS)


def calls(prompts: list[dict]) -> list[str]:
    """The names of the tools the model called in the answers recorded with `prompts`."""
    return [b["name"] for r in prompts for b in r.get("answer", {}).get("content", []) if b.get("type") == "tool_use"]


def reset() -> None:
    """The world before the first alert: clears every record and sets up the services."""
    for record in (app.ERROR_RATE, app.DEPLOYS, app.STATUS, app.PAGES, app.LEGACY, app.SLOW, app.FLAKY, app.RAN):
        record.clear()
    for log in (app.LOG, app.SENT, app.PROMPTS):
        log.clear()
    app.VENDOR = asyncio.Event()
    app.ERROR_RATE.update({"checkout": 6.0, "payments": 9.0})
    app.LEGACY.add("checkout")  # The deploy tracker fails for good.
    app.DEPLOYS["payments"] = {"version": "v42", "minutes_ago": 12}
    app.FLAKY["payments"] = 1  # The deploy tracker drops the first connection.
    app.SLOW.add("eu-west-1")  # The status page hangs until VENDOR is set.
    app.STATUS["eu-west-1"] = "degraded networking in eu-west-1"


CHANGE = "INSERT INTO ops.changes VALUES ('checkout', 'feature flag new-cart turned on', '2026-11-26T09:40')"
CHECKOUT = "INSERT INTO ops.alerts VALUES ('A-1', 'checkout', 'eu-west-1', 'error_rate', 'payments-oncall')"
PAYMENTS = "INSERT INTO ops.alerts VALUES ('A-2', 'payments', 'us-east-1', 'error_rate', 'payments-oncall')"


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    reset()
    async with running_demo("agent_oncall", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        demo.sql(CHANGE)
        try:
            print(
                "\n1. checkout fails 6% of requests. The deploy tracker cannot help; the status page hangs", flush=True
            )
            demo.sql(CHECKOUT)
            a = await story.drive(demo, lambda: assessment(demo, "A-1"), what="A-1's assessment")
            await story.quiet(turns, idle=8)
            story.said(app.PROMPTS)
            print(f"      assessment: {a}", flush=True)
            print(f"      pages: {app.PAGES}; observable bodies run: {dict(app.RAN)}", flush=True)
            story.check(demo.client.describe("oncall_triage", "A-1").status == "live", "the case is live, not failed")
            story.check(app.RAN["recent_deploys"] <= 1, "the permanent failure was not retried")
            story.check(app.RAN["cloud_status"] <= 1, "the hanging status page was called at most once")
            told = [
                b for r in app.PROMPTS for m in r["messages"] if isinstance(m["content"], list) for b in m["content"]
            ]
            deploys = [
                b["content"] for b in told if b.get("type") == "tool_result" and "legacy pipeline" in b["content"]
            ]
            if app.RAN["recent_deploys"]:
                story.check(deploys, "the model was told why the deploy tracker failed (show_errors=True)")
            story.check(
                "degraded networking" not in str(app.PROMPTS), "the status page's answer never reached the model"
            )
            story.check(
                all((p["alert_id"], p["team"]) == ("A-1", "payments-oncall") for p in app.SENT),
                f"every page is for this alert and its team ({app.SENT})",
            )

            print("\n2. Two refreshes of the error rate, unchanged; the status page answers late", flush=True)
            mark, ran = turns(), app.RAN["error_rate"]
            assert app.VENDOR is not None
            app.VENDOR.set()
            await story.drive(demo, lambda: app.RAN["error_rate"] >= ran + 2, what="two more fetches of the error rate")
            await asyncio.sleep(3)
            story.check(turns() == mark, f"no model was asked ({app.RAN['error_rate'] - ran} fetches)")
            story.check(
                "degraded networking" not in str(app.PROMPTS), "the late answer was not shown: the timeout stands"
            )

            print("\n3. checkout fails 35% of requests", flush=True)
            mark, paged = turns(), "A-1" in app.PAGES
            app.ERROR_RATE["checkout"] = 35.0
            await story.drive(demo, lambda: turns() > mark, what="the model to be asked again")
            await story.quiet(turns)
            await story.drive(demo, lambda: assessment(demo, "A-1"), what="A-1's assessment")
            await asyncio.sleep(3)
            story.said(app.PROMPTS, mark)
            print(f"      assessment: {assessment(demo, 'A-1')}; paging calls: {app.LOG}", flush=True)
            story.check(
                turns() > mark, f"a refreshed answer that differs asked the model again ({turns() - mark} turns)"
            )
            if paged and "A-1" in app.PAGES:
                story.check(
                    "resolve A-1" not in app.LOG, "a new severity edited the page in place: never resolved and re-sent"
                )
            story.check(sum(1 for line in app.LOG if line.startswith("page A-1")) <= 1, "A-1 was paged at most once")

            print("\n4. checkout recovers: 0.3% of requests fail, though the alert still fires", flush=True)
            mark = turns()
            app.ERROR_RATE["checkout"] = 0.3
            await story.drive(demo, lambda: turns() > mark, what="the model to be asked again")
            await story.quiet(turns)
            a = await story.drive(demo, lambda: assessment(demo, "A-1"), what="A-1's assessment")
            await asyncio.sleep(3)
            story.said(app.PROMPTS, mark)
            print(f"      assessment: {a}; paging calls: {app.LOG}", flush=True)
            if a["severity"] == "none" and not any(n == "page_oncall" for n in calls(app.PROMPTS[mark:])):
                await story.drive(demo, lambda: "A-1" not in app.PAGES, what="the page to be resolved")
                story.check("A-1" not in app.PAGES, "the model stopped paging and the engine resolved the page")
            else:
                print(f"      the model still judged it {a['severity']}: no resolution to check", flush=True)

            print("\n5. payments fails 9% of requests. The deploy tracker drops its first connection", flush=True)
            mark, ran = turns(), app.RAN["recent_deploys"]
            demo.sql(PAYMENTS)
            a = await story.drive(demo, lambda: assessment(demo, "A-2"), what="A-2's assessment")
            await story.quiet(turns, idle=8)
            story.said(app.PROMPTS, mark)
            print(f"      assessment: {a}; pages: {app.PAGES}", flush=True)
            if app.RAN["recent_deploys"] > ran:
                story.check(app.RAN["recent_deploys"] - ran == 2, "the dropped connection was retried once by retry=")
                story.check(
                    "connection reset" not in str(app.PROMPTS[mark:]), "the model never saw the dropped connection"
                )
            story.check(
                all(p["team"] == "payments-oncall" for p in app.SENT if p["alert_id"] == "A-2"),
                "A-2's page is for its team",
            )

            print("\n6. A-2 stops firing", flush=True)
            mark = turns()
            demo.sql("DELETE FROM ops.alerts WHERE alert_id = 'A-2'")
            await story.drive(demo, lambda: "A-2" not in app.PAGES, what="A-2's page to be resolved")
            await asyncio.sleep(3)
            story.check("A-2" not in app.PAGES and turns() == mark, "its page was resolved and no model was asked")
            print(
                f"   model turns: {turns()}; observable bodies run: {dict(app.RAN)}; paging calls: {app.LOG}",
                flush=True,
            )

        finally:
            assert app.VENDOR is not None
            app.VENDOR.set()  # Let a hanging status page return, so the runtime stops cleanly.
    story.finish()


if __name__ == "__main__":
    main(run)
