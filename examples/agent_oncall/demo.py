"""On-call triage on `mz_agents.agent`, narrated and checked: three services asked at once, one failing
for good and one hanging past its timeout; an error rate refreshed with no change, then climbing, then
recovering, with the page following it; and a flaky tracker, a model that oversteps, and an alert that
stops firing.

python -m examples.agent_oncall.demo [--keep]
"""

from __future__ import annotations

import asyncio
import json
import time

from examples.agent_oncall import app
from examples.harness import Demo, main, running_demo

# The story races a 5s timeout and a 15s refresh against observable bodies. Ten times faster, half a
# second is not enough for an observable body to start on a busy machine, so the tests run it at twice.
TEST_TIME_SCALE = 2

WAIT = 120  # Seconds. Generous: a shared, busy Materialize can take a while to run a case or admit effects.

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


def asked(alert: str) -> list[dict]:
    return [r for r in app.PROMPTS if f"alert={alert} " in r["messages"][0]["content"]]


def results(alert: str, turn: int) -> dict[str, dict]:
    """The tool results the model was shown after its `turn`-th turn of `alert`'s newest request, by tool."""
    request = next(r for r in reversed(asked(alert)) if len(r["messages"]) > 2 * turn)
    names = {b["id"]: b["name"] for b in request["messages"][2 * turn - 1]["content"]}
    return {names[b["tool_use_id"]]: b for b in request["messages"][2 * turn]["content"]}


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
    reset()
    async with running_demo("agent_oncall", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.sql(CHANGE)
        try:
            await fan_out(demo)
            await refreshed(demo)
            await climbing(demo)
            await recovered(demo)
            await flaky(demo)
        finally:
            assert app.VENDOR is not None
            app.VENDOR.set()  # Let a hanging status page return, so the runtime stops cleanly.
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}; observable bodies run: {dict(app.RAN)}")
        demo.say(f"paging calls, in order: {app.LOG}")


async def fan_out(demo: Demo) -> None:
    demo.say("\n1. A-1 fires: checkout in eu-west-1 is failing 6% of requests")
    started = time.monotonic()
    demo.sql(CHECKOUT)
    await demo.until(lambda: app.PAGES.get("A-1") == "sev2", "the sev2 page", timeout=WAIT)
    a = await demo.until(lambda: assessment(demo, "A-1"), "A-1's assessment", timeout=WAIT)
    took = time.monotonic() - started
    assert a["severity"] == "sev2", a
    assert len(app.PROMPTS) == 3, len(app.PROMPTS)  # Ask all three; read the change calendar; page and assess.
    first = asked("A-1")[0]
    assert {s["name"] for s in first["tools"]} == {
        "error_rate",
        "recent_deploys",
        "cloud_status",
        "last_change",
        "page_oncall",
        "final_result",
    }
    assert all(
        s["input_schema"]["properties"] == {}
        for s in first["tools"]
        if s["name"] not in ("page_oncall", "final_result")
    )
    shown = results("A-1", 1)
    assert not shown["error_rate"].get("is_error")
    assert json.loads(shown["error_rate"]["content"])["errors_pct"] == 6  # The record holds 6.0 as 6.
    assert shown["recent_deploys"]["is_error"] and "legacy pipeline" in shown["recent_deploys"]["content"]
    assert shown["cloud_status"]["is_error"] and "no answer" in shown["cloud_status"]["content"]
    assert app.RAN["recent_deploys"] == 1 and app.RAN["cloud_status"] == 1
    assert "feature flag new-cart" in a["summary"] and "cloud status unknown" in a["summary"]
    assert app.LOG == ["page A-1 sev2"]
    assert (app.SENT[0]["alert_id"], app.SENT[0]["team"]) == ("A-1", "payments-oncall")
    demo.say("   in its first turn the model asked for the error rate, the last deploy and the cloud status at once.")
    demo.say(
        f"   the deploy tracker failed for good, and the model was told why: {shown['recent_deploys']['content']!r}"
    )
    demo.say(
        f"   the status page hung past its {app.VENDOR_TIMEOUT.seconds}s timeout: {shown['cloud_status']['content']!r}"
    )
    demo.say("   the model read the change calendar instead, then paged sev2:")
    demo.say(f"   {a['summary']!r} ({took:.1f}s from the alert to the assessment)")


async def refreshed(demo: Demo) -> None:
    demo.say("\n2. Time passes. The error rate is fetched again, and the status page finally answers")
    prompts, ran = len(app.PROMPTS), app.RAN["error_rate"]
    assert app.VENDOR is not None
    app.VENDOR.set()
    await demo.until(
        lambda: demo.query("SELECT 1 FROM results WHERE result::text LIKE '%degraded networking%'"),
        "the status page's late answer to be recorded",
        timeout=WAIT,
    )
    await demo.until(lambda: app.RAN["error_rate"] >= ran + 2, "two more fetches of the error rate", timeout=WAIT)
    await demo.until(lambda: assessment(demo, "A-1"), "A-1's run to finish", timeout=WAIT)
    assert len(app.PROMPTS) == prompts, "an unchanged answer asked the model"
    assert app.LOG == ["page A-1 sev2"] and app.RAN["cloud_status"] == 1
    assert "cloud status unknown" in assessment(demo, "A-1")["summary"]
    demo.say(
        f"   the error rate was fetched {app.RAN['error_rate'] - ran} more times and was still 6%: no model asked,"
    )
    demo.say("   nothing sent. The status page's late answer was recorded and never shown: the timeout stands")


async def climbing(demo: Demo) -> None:
    demo.say("\n3. The outage spreads: checkout is failing 30% of requests")
    prompts = len(app.PROMPTS)
    app.ERROR_RATE["checkout"] = 30.0
    await demo.until(lambda: app.PAGES.get("A-1") == "sev1", "the page to go to sev1", timeout=WAIT)
    await demo.until(
        lambda: (o := assessment(demo, "A-1")) and o["severity"] == "sev1" and o, "the new assessment", timeout=WAIT
    )
    assert len(app.PROMPTS) - prompts == 2  # The first turn replayed; the two after it saw another error rate.
    assert app.LOG == ["page A-1 sev2", "repage A-1 sev1"], app.LOG
    assert app.RAN["recent_deploys"] == 1 and app.RAN["cloud_status"] == 1
    demo.say("   the next fetch differed, so the model was asked again from the turn after it: it chose sev1.")
    demo.say("   severity is part of the page, and the action has update=: the page was raised in place, not")
    demo.say("   resolved and sent again. The failed tracker and the timed-out status page were not asked again")


async def recovered(demo: Demo) -> None:
    demo.say("\n4. A fix rolls out: checkout is failing 0.4% of requests, though the alert still fires")
    prompts = len(app.PROMPTS)
    app.ERROR_RATE["checkout"] = 0.4
    await demo.until(lambda: "A-1" not in app.PAGES, "the page to be resolved", timeout=WAIT)
    a = await demo.until(
        lambda: (o := assessment(demo, "A-1")) and o["severity"] == "none" and o, "the new assessment", timeout=WAIT
    )
    assert len(app.PROMPTS) - prompts == 2
    assert app.LOG[-1] == "resolve A-1" and len(app.LOG) == 3, app.LOG
    assert demo.client.describe("oncall_triage", "A-1").status == "live"
    demo.say(f"   asked again, the model no longer pages: {a['summary']!r}")
    demo.say("   the engine resolved the page. No row changed: a refreshed observation alone took it back")


async def flaky(demo: Demo) -> None:
    demo.say("\n5. A-2 fires: payments in us-east-1. The deploy tracker drops the first connection")
    prompts, ran = len(app.PROMPTS), app.RAN["recent_deploys"]
    demo.sql(PAYMENTS)
    await demo.until(lambda: app.PAGES.get("A-2") == "sev2", "A-2's page", timeout=WAIT)
    a = await demo.until(lambda: assessment(demo, "A-2"), "A-2's assessment", timeout=WAIT)
    assert len(app.PROMPTS) - prompts == 3  # Ask all three; check the status page again; page and assess.
    assert app.RAN["recent_deploys"] - ran == 2  # Dropped once, then answered on the retry.
    first, second = results("A-2", 1), results("A-2", 2)
    assert not first["recent_deploys"].get("is_error") and "v42" in first["recent_deploys"]["content"]
    assert first["cloud_status"]["is_error"] and "not permitted" in first["cloud_status"]["content"]
    assert second["cloud_status"]["content"] == "all systems operational"
    assert "deployed v42" in a["summary"], a
    demo.say("   the tracker's body raised ConnectionError once; retry= tried again and the model saw only v42")
    demo.say("   the model also tried to read us-east-1's status page by naming the region. The region is bound,")
    demo.say(f"   so it was told {first['cloud_status']['content']!r} and asked again without it")
    demo.say(f"   it paged sev2: {a['summary']!r}")

    demo.say("\n6. A-2 stops firing")
    prompts = len(app.PROMPTS)
    demo.sql("DELETE FROM ops.alerts WHERE alert_id = 'A-2'")
    await demo.until(lambda: "A-2" not in app.PAGES, "A-2's page to be resolved", timeout=WAIT)
    assert len(app.PROMPTS) == prompts and app.LOG[-1] == "resolve A-2"
    demo.say("   its case ended, and the engine resolved its page. No model was asked")


if __name__ == "__main__":
    main(run)
