"""Incident triage, live: the model queries its way to a cause, the on-call
rotation hands over mid-incident, and a resolution ends it.

    python -m examples.workflows.incident_triage.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.harness import Demo, main, running_demo
from examples.workflows.incident_triage import app

WAIT = 180  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

SETUP = """
CREATE SCHEMA ops;
CREATE TABLE ops.incidents_opened (incident_id text, service text, title text, opened_at timestamptz);
CREATE TABLE ops.errors (service text, at timestamptz, errors int);
CREATE TABLE ops.deploys (service text, version text, deployed_at timestamptz);
CREATE TABLE ops.service_owners (service text, team text);
CREATE TABLE ops.oncall (team text, engineer text);
CREATE TABLE ops.resolutions (incident_id text, note text);
INSERT INTO ops.errors VALUES
    ('ledger', '2026-11-23 14:10+00', 410), ('ledger', '2026-11-23 14:11+00', 230),
    ('checkout', '2026-11-23 14:10+00', 120), ('checkout', '2026-11-23 14:11+00', 90),
    ('search', '2026-11-23 14:10+00', 3);
INSERT INTO ops.deploys VALUES
    ('ledger', 'v7.2', '2026-11-20 09:00+00'), ('ledger', 'v7.3', '2026-11-23 14:05+00'),
    ('checkout', 'v31', '2026-11-18 16:00+00');
INSERT INTO ops.service_owners VALUES ('ledger', 'payments-core'), ('checkout', 'storefront'), ('search', 'discovery');
INSERT INTO ops.oncall VALUES ('payments-core', 'sam'), ('storefront', 'lee'), ('discovery', 'kim');
"""


def runs(demo: Demo) -> int:
    return demo.query("SELECT count(*) FROM runs WHERE workflow = 'incident_triage' AND case_id = 'inc-1'")[0][0]


def caught_up(demo: Demo) -> bool:
    """Whether the latest run saw every effect outcome: a confirmed page re-runs the body that maintains it."""
    rows = demo.query(
        "SELECT (SELECT max(read_at) FROM runs WHERE workflow = 'incident_triage')"
        " >= (SELECT max(at) FROM outbox WHERE workflow = 'incident_triage')"
    )
    return bool(rows[0][0])


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for log in (app.QUERIES, app.STATUS, app.PAGES, app.LOG, app.PROMPTS):
        log.clear()
    async with running_demo(
        "incident_triage", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        app.DATABASE_URL = demo.conn.info.dsn
        await opened(demo)
        await handoff(demo)
        await resolved(demo)


async def opened(demo: Demo) -> None:
    demo.say("\n1. 14:12: an incident opens on checkout: 'Checkout failing for some customers'")
    demo.sql(
        "INSERT INTO ops.incidents_opened VALUES ('inc-1', 'checkout', 'Checkout failing for some customers', now())"
    )
    await demo.until(
        lambda: ("inc-1", "sam") in app.PAGES and app.STATUS, "the page and the status update", timeout=WAIT
    )
    assert len(app.PROMPTS) == 4 and len(app.QUERIES) == 3
    demo.say("   the model ran three read-only queries, one loop iteration each:")
    for sql in app.QUERIES:
        demo.say(f"     {sql}")
    demo.say("   and concluded: the noise on checkout comes from ledger, owned by payments-core")
    demo.say(f"   posted: {app.STATUS[0]['text']!r}; paged sam, payments-core's on-call")


async def handoff(demo: Demo) -> None:
    demo.say("\n2. Errors keep pouring in; then the on-call rotation hands payments-core from sam to ana")
    await demo.until(lambda: caught_up(demo), "the runs that read the effects' outcomes", timeout=WAIT)
    before = runs(demo)
    demo.sql(
        "INSERT INTO ops.errors VALUES ('ledger', '2026-11-23 14:12+00', 380), ('search', '2026-11-23 14:12+00', 900)"
    )
    await asyncio.sleep(3)
    assert runs(demo) == before, "new telemetry woke the case"
    demo.sql("UPDATE ops.oncall SET engineer = 'ana' WHERE team = 'payments-core'")
    await demo.until(lambda: {("inc-1", "ana")} == app.PAGES, "the page to move to ana", timeout=WAIT)
    assert runs(demo) > before and "resolve sam" in app.LOG
    assert len(app.PROMPTS) == 4 and len(app.QUERIES) == 3
    demo.say("   new telemetry woke nothing: the body reads it only through the recorded query observable")
    demo.say("   the handoff re-ran the body, which skipped the sealed loop: still 4 model calls, 3 queries")
    demo.say("   sam's page was resolved and ana was paged; the status update was not posted again")


async def resolved(demo: Demo) -> None:
    demo.say("\n3. payments-core rolls ledger back to v7.2 and records the resolution")
    demo.sql("INSERT INTO ops.resolutions VALUES ('inc-1', 'rolled ledger back to v7.2')")
    res = await demo.until(lambda: demo.client.result("incident_triage", "inc-1"), "inc-1 to finish", timeout=WAIT)
    await demo.until(lambda: not app.PAGES and len(app.STATUS) == 2, "the page to be resolved", timeout=WAIT)
    assert [s["kind"] for s in app.STATUS] == ["investigating", "resolved"]
    assert res.output.startswith("sev1: ledger is failing (640 errors) since deploy v7.3"), res.output
    demo.say(f"   the case ended: {res.output!r}")
    demo.say(f"   posted {app.STATUS[1]['text']!r}; ana's page was resolved, since the ending run no longer pages")


if __name__ == "__main__":
    main(run)
