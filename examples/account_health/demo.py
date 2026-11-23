"""Account health, live: a usage drop explained by a bad release, usage ticking
in during the week, a recovery, and a quiet holiday week.

    python -m examples.account_health.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.account_health import app
from examples.harness import Demo, main, running_demo

WAIT = 180  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA cs;
CREATE TABLE cs.accounts (account_id text, name text, csm text);
CREATE TABLE cs.weekly_usage (account_id text, week int, sessions int);
CREATE TABLE cs.current_week (week int);
CREATE VIEW cs.usage_drops AS
    SELECT cur.account_id, cur.week, 100 - 100 * cur.sessions / prev.sessions AS drop_pct
    FROM cs.weekly_usage cur
    JOIN cs.current_week w ON cur.week = w.week
    JOIN cs.weekly_usage prev ON prev.account_id = cur.account_id AND prev.week = cur.week - 1
    WHERE cur.sessions * 10 < prev.sessions * 7;
INSERT INTO cs.accounts VALUES ('acme', 'Acme Corp', 'priya');
INSERT INTO cs.current_week VALUES (47);
INSERT INTO cs.weekly_usage VALUES ('acme', 46, 1000);
"""


def runs(demo: Demo) -> int:
    return demo.query("SELECT count(*) FROM runs WHERE workflow = 'account_health' AND case_id LIKE 'acme%'")[0][0]


def caught_up(demo: Demo) -> bool:
    """Whether the latest run saw every effect outcome: a confirmed effect re-runs the body that maintains it."""
    rows = demo.query(
        "SELECT (SELECT max(read_at) FROM runs WHERE workflow = 'account_health')"
        " >= (SELECT max(at) FROM outbox WHERE workflow = 'account_health')"
    )
    return bool(rows[0][0])


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for world in (app.FEATURES, app.TICKETS, app.RELEASES, app.TASKS, app.DRAFTS):
        world.clear()
    for log in (app.BUGS, app.LOG, app.PROMPTS):
        log.clear()
    app.FEATURES[("acme", 47)] = {"dashboards": [400, 380], "exports": [500, 40], "alerts": [100, 95]}
    app.FEATURES[("acme", 48)] = {"dashboards": [400, 180], "exports": [500, 230], "alerts": [100, 45]}
    app.TICKETS["acme"] = [{"week": 47, "subject": "Exports time out on large reports"}]
    app.RELEASES[47] = [{"version": "4.2", "feature": "exports", "known_issue": "ENG-412"}]
    async with running_demo(
        "account_health", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        await drop(demo)
        await ticks(demo, time_scale)
        await recovery(demo)
        await next_week(demo)


async def drop(demo: Demo) -> None:
    demo.say("\n1. Week 47: Acme's sessions fall from 1000 to 515")
    demo.sql("INSERT INTO cs.weekly_usage VALUES ('acme', 47, 515)")
    await demo.until(
        lambda: "acme" in app.TASKS and app.BUGS and "acme" in app.DRAFTS, "the task, bug link and draft", timeout=WAIT
    )
    assert sorted(app.LOG[:3]) == ["recent_tickets", "release_notes", "usage_by_feature"]
    assert len(app.PROMPTS) == 1
    assert {("acme", "ENG-412")} == app.BUGS
    demo.say("   three lookups in one round, then one model call. Its finding:")
    demo.say(f"   task for priya: {app.TASKS['acme']!r}")
    demo.say(f"   linked bug ENG-412; drafted: {app.DRAFTS['acme']!r}")


async def ticks(demo: Demo, time_scale: float) -> None:
    demo.say("\n2. More of week 47's usage ticks in: 515, then 560, then 600 sessions")
    await demo.until(lambda: caught_up(demo), "the runs that read the effects' outcomes", timeout=WAIT)
    before, log = runs(demo), list(app.LOG)
    for sessions in (560, 600):
        demo.sql("UPDATE cs.weekly_usage SET sessions = %s WHERE account_id = 'acme' AND week = 47", [sessions])
        await asyncio.sleep(1 / time_scale)
    await demo.until(lambda: runs(demo) > before, "the body to see the new drop_pct", timeout=WAIT)
    await asyncio.sleep(3)  # Long enough for an edit to reach the CRM, if there were one.
    assert len(app.PROMPTS) == 1 and log == app.LOG, app.LOG[len(log) :]
    demo.say("   the body re-ran on the new drop_pct, but the investigation is keyed by the week:")
    demo.say("   it answered from its seal, the task and draft came out the same, and nothing was edited")


async def recovery(demo: Demo) -> None:
    demo.say("\n3. ENG-412 is fixed; week 47 ends at 940 sessions")
    demo.sql("UPDATE cs.weekly_usage SET sessions = 940 WHERE account_id = 'acme' AND week = 47")
    await demo.until(
        lambda: not app.TASKS and not app.BUGS and not app.DRAFTS, "everything to be withdrawn", timeout=WAIT
    )
    assert {"close_task", "unlink_bug", "discard_draft"} <= set(app.LOG)
    demo.say("   Acme left the view of drops: the task was closed, the bug unlinked, the draft discarded")


async def next_week(demo: Demo) -> None:
    demo.say("\n4. Week 48, Thanksgiving: sessions fall to 455, across every feature")
    demo.sql("INSERT INTO cs.weekly_usage VALUES ('acme', 48, 455)")
    demo.sql("UPDATE cs.current_week SET week = 48")
    await demo.until(lambda: "acme" in app.TASKS and "acme" in app.DRAFTS, "a new task and draft", timeout=WAIT)
    assert len(app.PROMPTS) == 2 and not app.BUGS
    assert demo.client.stays("account_health", "acme") == ["acme", "acme~1"]
    demo.say("   a new stay of Acme's row, a new investigation. No bug this time, so no link:")
    demo.say(f"   task: {app.TASKS['acme']!r}")
    demo.say(f"   draft: {app.DRAFTS['acme']!r}")


if __name__ == "__main__":
    main(run)
