"""The logistics story, live: a sailing slips, space disappears mid-approval,
the agent re-decides, rebooks, and tells the customer.

    python -m examples.rebooking.demo [--keep]
"""

from __future__ import annotations

import ast
from typing import Any

from examples.harness import Demo, main, running_demo
from examples.rebooking import app
from mz_agents.protocol import ModelCallRequest
from mz_agents.runtime.models import FakeModel, Model, prompt_text

SETUP = """
CREATE SCHEMA logistics;
CREATE TABLE logistics.alerts (case_id text, container_id text, sailing_id text, raised_at timestamptz);
CREATE TABLE logistics.containers (container_id text, customer_id text, sailing_id text, reefer bool,
                                   deliver_by timestamptz);
CREATE TABLE logistics.sailings (sailing_id text, route text, eta timestamptz, free_teu int);
CREATE VIEW logistics.routes AS
    SELECT route, jsonb_agg(sailing_id ORDER BY sailing_id) AS sailings
    FROM logistics.sailings GROUP BY route;
CREATE TABLE logistics.rebook_policy (auto_limit_cents int);
INSERT INTO logistics.rebook_policy VALUES (150000);
INSERT INTO logistics.sailings VALUES
    ('S-1', 'SHA-RTM', '2026-11-14 00:00+00', 0),
    ('S-2', 'SHA-RTM', '2026-11-15 00:00+00', 4),
    ('S-3', 'SHA-RTM', '2026-11-16 00:00+00', 12),
    ('S-4', 'SIN-HAM', '2026-11-20 00:00+00', 0),
    ('S-5', 'SIN-HAM', '2026-11-21 00:00+00', 6);
INSERT INTO logistics.containers VALUES
    ('C-7', 'K-1', 'S-1', true, '2026-11-17 00:00+00'),
    ('C-8', 'K-2', 'S-4', true, '2026-11-22 00:00+00');
"""


def answer(req: ModelCallRequest) -> Any:
    """Picks the earliest sailing offered, or holds when there is none."""
    text = prompt_text(req)
    options = ast.literal_eval(text.split("arrive in time: ", 1)[1].split(". Answer", 1)[0])
    if not options:
        return {"kind": "hold"}
    return {"kind": "rebook", "to": min(options, key=lambda o: o[1])[0]}


def plans(fake: FakeModel) -> list[str]:
    return [prompt_text(r).split("arrive in time: ", 1)[1].split(". Answer", 1)[0] for r in fake.calls]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.QUOTES.clear()
    app.QUOTES.update({"S-2": 240000, "S-3": 120000, "S-5": 90000})
    app.BOOKINGS.clear()
    app.NOTICES.clear()
    fake = FakeModel(answer)
    async with running_demo("rebooking", app.ENDPOINT, SETUP, [Model("default", "fake-1", fake)],
                            keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        await story_of_c7(demo, fake)
        await story_of_c8(demo)


async def story_of_c7(demo: Demo, fake: FakeModel) -> None:
    demo.say("\nC-7 (refrigerated, due Nov 17) is booked on S-1")
    demo.sql("UPDATE logistics.sailings SET eta = '2026-11-21 00:00+00' WHERE sailing_id = 'S-1'")
    demo.sql("INSERT INTO logistics.alerts VALUES ('case-7', 'C-7', 'S-1', now())")
    demo.say("   S-1 slips to Nov 21; an alert opens case-7")

    req = await demo.until(lambda: next((a for a in demo.client.approvals("ops") if a.case_id == "case-7"), None),
                           "the ops approval")
    assert req.show == {"to": "S-2", "cost_cents": 240000}, req.show
    demo.say(f"   the agent picked S-2 (arrives Nov 15); the quote is ${req.show['cost_cents'] // 100}, "
             f"over the $1500 limit, so it asks ops")

    demo.sql("UPDATE logistics.sailings SET free_teu = 0 WHERE sailing_id = 'S-2'")
    demo.say("   another shipper takes the last space on S-2 while the request waits...")
    await demo.until(lambda: app.BOOKINGS, "the rebooking")
    assert [a for a in demo.client.approvals("ops") if a.case_id == "case-7"] == []
    assert plans(fake) == ["[['S-2', '2026-11-15'], ['S-3', '2026-11-16']]", "[['S-3', '2026-11-16']]"]
    assert app.BOOKINGS == [{"container_id": "C-7", "to": "S-3"}]
    demo.say("   ...the stale request left the queue; re-decided with S-3 only ($1200, under the limit): rebooked")
    demo.say(f"   before the carrier's CDC arrives, current shows C-7 on "
             f"{demo.current('row:logistics.containers/C-7/sailing_id')}")

    # The carrier's CDC catches up with the prediction.
    demo.sql("UPDATE logistics.containers SET sailing_id = 'S-3' WHERE container_id = 'C-7'")
    demo.sql("UPDATE logistics.sailings SET free_teu = 11 WHERE sailing_id = 'S-3'")
    res = await demo.until(lambda: demo.client.result("container_exception", "case-7"), "case-7 to finish")
    assert res.output == {"rebooked_to": "S-3", "cost_cents": 120000}, res
    await demo.until(lambda: [n for n in app.NOTICES if n["case_id"] == "case-7"], "the customer notice")
    assert len(fake.calls) == 2  # S-3's free space changed after the rebooking, but not the prompt.
    runs = demo.query("SELECT version, status, reason FROM runs WHERE case_id = 'case-7' ORDER BY version")
    demo.say("   CDC arrived; the customer was told. Why each run happened:")
    for version, status, reason in runs:
        demo.say(f"     r{version} {status:8} {reason}")


async def story_of_c8(demo: Demo) -> None:
    demo.say("\nC-8 (due Nov 22) is booked on S-4")
    demo.sql("UPDATE logistics.sailings SET eta = '2026-11-25 00:00+00' WHERE sailing_id = 'S-4'")
    app.QUOTES["S-5"] = 200000
    demo.sql("INSERT INTO logistics.alerts VALUES ('case-8', 'C-8', 'S-4', now())")
    await demo.until(lambda: next((a for a in demo.client.approvals("ops") if a.case_id == "case-8"), None),
                     "the ops approval")
    demo.say("   S-4 slips to Nov 25; the agent wants S-5 for $2000 and asks ops")
    demo.sql("UPDATE logistics.sailings SET eta = '2026-11-21 00:00+00' WHERE sailing_id = 'S-4'")
    res = await demo.until(lambda: demo.client.result("container_exception", "case-8"), "case-8 to finish")
    assert res.output == {"action": "none"}
    assert [a for a in demo.client.approvals("ops") if a.case_id == "case-8"] == []
    assert not [b for b in app.BOOKINGS if b["container_id"] == "C-8"]
    demo.say("   S-4 recovers to Nov 21 before anyone answers: the request is withdrawn, nothing is rebooked")


if __name__ == "__main__":
    main(run)
