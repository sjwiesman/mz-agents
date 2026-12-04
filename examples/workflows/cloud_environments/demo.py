"""The lifecycle of cloud environments, live: a trial that is upgraded, warned,
suspended, extended and paid for; a trial that lapses and is wiped; and an
environment its customer deletes.

    python -m examples.workflows.cloud_environments.demo [--keep]
"""

from __future__ import annotations

from examples.harness import Demo, main, running_demo
from examples.workflows.cloud_environments import app

SETUP = """
CREATE SCHEMA cloud;
CREATE SCHEMA billing;
CREATE SCHEMA sales;
CREATE TABLE cloud.environments (env_id text, customer text);
CREATE TABLE billing.paid_plans (env_id text);
CREATE TABLE sales.trial_grants (env_id text, size text, ends_at timestamptz);
CREATE TABLE cloud.wipe_requests (env_id text);
CREATE TABLE cloud.trial_policy (warn_before interval, wipe_after interval);
-- The deadlines each trial has passed, as temporal filters: a row appears when the clock passes its time.
CREATE VIEW cloud.trial_deadlines AS
    SELECT t.env_id, 1 AS passed FROM sales.trial_grants t, cloud.trial_policy p
        WHERE mz_now() >= t.ends_at - p.warn_before
    UNION ALL SELECT t.env_id, 2 FROM sales.trial_grants t WHERE mz_now() >= t.ends_at
    UNION ALL SELECT t.env_id, 3 FROM sales.trial_grants t, cloud.trial_policy p
        WHERE mz_now() >= t.ends_at + p.wipe_after;
CREATE VIEW cloud.trial_phases AS
    SELECT t.env_id, coalesce(max(d.passed), 0) AS passed
    FROM sales.trial_grants t LEFT JOIN cloud.trial_deadlines d ON d.env_id = t.env_id
    GROUP BY t.env_id;
CREATE VIEW cloud.lifecycle AS
    SELECT e.env_id, e.customer,
           CASE WHEN p.env_id IS NOT NULL THEN 'paid' ELSE 'trial_' || t.size END AS plan,
           CASE WHEN p.env_id IS NOT NULL OR ph.passed = 0 THEN 'active'
                WHEN ph.passed = 1 THEN 'ending' WHEN ph.passed = 2 THEN 'expired' ELSE 'wipe' END AS phase,
           w.env_id IS NOT NULL AS wipe_requested
    FROM cloud.environments e
    LEFT JOIN billing.paid_plans p ON p.env_id = e.env_id
    LEFT JOIN sales.trial_grants t ON t.env_id = e.env_id
    LEFT JOIN cloud.trial_phases ph ON ph.env_id = e.env_id
    LEFT JOIN cloud.wipe_requests w ON w.env_id = e.env_id
    WHERE p.env_id IS NOT NULL OR t.env_id IS NOT NULL;
INSERT INTO cloud.trial_policy VALUES ('7 days', '14 days');
"""


def sent(action: str, env_id: str, **match: object) -> list[dict]:
    return [
        a
        for name, a in app.SENT
        if name == action and a["env_id"] == env_id and all(a[k] == v for k, v in match.items())
    ]


def emails(env_id: str) -> list[str]:
    return [a["kind"] for a in sent("email.send", env_id)]


def ahead(seconds: float) -> str:
    return f"{seconds:.3f} seconds"


DAY = 86400.0


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SENT.clear()
    async with running_demo(
        "cloud_environments", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale
    ) as demo:
        # Production windows (see SETUP). The demo does not wait days for them: it moves trial end dates
        # instead, which moves every deadline computed from them, so each state it checks lasts until the
        # demo moves the date again.
        await story_of_env1(demo)
        await story_of_env2(demo, time_scale)
        await story_of_env3(demo)
        assert sent("cloud.wipe", "env-1") == [], "a paid environment is never wiped"


def ends_in(demo: Demo, env_id: str, seconds: float) -> None:
    demo.sql("UPDATE sales.trial_grants SET ends_at = now() + %s::interval WHERE env_id = %s", [ahead(seconds), env_id])


async def story_of_env1(demo: Demo) -> None:
    demo.say("\nenv-1 (Acme) starts a small trial that ends in 14 days")
    demo.sql("INSERT INTO cloud.environments VALUES ('env-1', 'acme')")
    demo.sql("INSERT INTO sales.trial_grants VALUES ('env-1', 'small', now() + interval '14 days')")
    await demo.until(lambda: sent("cloud.set_limits", "env-1"), "env-1's limits")
    assert sent("cloud.set_limits", "env-1") == [
        {"env_id": "env-1", "plan": "trial_small", "max_cluster_size": "25cc", "max_clusters": 1}
    ]
    demo.say("   limits set for a small trial: one cluster up to 25cc")

    demo.sql("UPDATE sales.trial_grants SET size = 'large' WHERE env_id = 'env-1'")
    demo.say("   sales upgrades Acme to a large trial...")
    await demo.until(lambda: sent("cloud.change_limits", "env-1"), "env-1's limits to change")
    assert sent("cloud.change_limits", "env-1") == [
        {"env_id": "env-1", "plan": "trial_large", "max_cluster_size": "200cc", "max_clusters": 2}
    ]
    assert sent("cloud.clear_limits", "env-1") == [] and len(sent("cloud.set_limits", "env-1")) == 1
    demo.say("   ...the limits were changed in place (update=change_limits), never cleared and set again")

    ends_in(demo, "env-1", 3 * DAY)
    demo.say("   (eleven days pass: the demo moves the trial's end to 3 days from now rather than wait)")
    await demo.until(lambda: "trial_ending" in emails("env-1"), "env-1's warning email")
    assert sent("cloud.suspend", "env-1") == []
    demo.say("   inside the 7-day window: the trial_ending email goes out")

    ends_in(demo, "env-1", -60)
    demo.say("   (and three more: the trial ended a minute ago)")
    await demo.until(lambda: sent("cloud.suspend", "env-1"), "env-1's suspension")
    await demo.until(lambda: "trial_expired" in emails("env-1"), "env-1's expiry email")
    demo.say("   env-1 is suspended and Acme is told")

    ends_in(demo, "env-1", 5 * DAY)
    demo.say("   sales extends the trial: it now ends in 5 days...")
    await demo.until(lambda: sent("cloud.resume", "env-1"), "env-1's suspension to be lifted")
    assert emails("env-1") == ["trial_ending", "trial_expired"]
    demo.say("   ...the deadlines moved, the suspension was lifted, and the warning (due again) was not resent")

    demo.sql("INSERT INTO billing.paid_plans VALUES ('env-1')")
    demo.say("   Acme pays")
    await demo.until(lambda: sent("cloud.change_limits", "env-1", plan="paid"), "env-1's paid limits")
    await demo.until(lambda: demo.client.outcome("environment", "env-1") == "paid", "env-1's outcome to be paid")
    assert len(sent("cloud.suspend", "env-1")) == 1 and len(sent("cloud.resume", "env-1")) == 1
    assert emails("env-1") == ["trial_ending", "trial_expired"]
    demo.say("   paid limits (up to 50 clusters of 3200cc), changed in place; no deadlines are left")


async def story_of_env2(demo: Demo, time_scale: float) -> None:
    # Real time: the trial ends a few seconds from now (fewer at a higher time scale), and the temporal
    # filter in cloud.trial_deadlines moves the row to "expired" when the clock passes its end.
    seconds = max(5 / time_scale, 1.0)
    demo.say(f"\nenv-2 (Globex) is on a small trial that ends in {seconds:.1f}s, and never pays")
    demo.sql("INSERT INTO cloud.environments VALUES ('env-2', 'globex')")
    demo.sql("INSERT INTO sales.trial_grants VALUES ('env-2', 'small', now() + %s::interval)", [ahead(seconds)])
    await demo.until(lambda: sent("cloud.suspend", "env-2"), "env-2's suspension")
    await demo.until(lambda: len(emails("env-2")) == 2, "env-2's emails")
    assert sorted(emails("env-2")) == ["trial_ending", "trial_expired"]
    demo.say("   the clock passes the trial's end: Globex is warned, then suspended and told")

    ends_in(demo, "env-2", -15 * DAY)
    demo.say("   (two weeks pass: the demo moves the trial's end to 15 days ago)")
    res = await demo.until(lambda: demo.client.result("environment", "env-2"), "env-2 to end")
    assert res.status == "done" and res.output == "wiped", res
    await demo.until(lambda: sent("cloud.wipe", "env-2"), "env-2's wipe")
    assert len(emails("env-2")) == 2 and len(sent("cloud.suspend", "env-2")) == 1
    assert sent("cloud.resume", "env-2") == [] and sent("cloud.clear_limits", "env-2") == []
    demo.say("   wiped, and the case ended 'wiped'. Ending committed what it maintained:")
    demo.say("   the suspension and the limits were never undone")


async def story_of_env3(demo: Demo) -> None:
    demo.say("\nenv-3 (Initech) is paid for, then its customer deletes it")
    demo.sql("INSERT INTO cloud.environments VALUES ('env-3', 'initech')")
    demo.sql("INSERT INTO billing.paid_plans VALUES ('env-3')")
    await demo.until(lambda: sent("cloud.set_limits", "env-3"), "env-3's limits")
    demo.sql("INSERT INTO cloud.wipe_requests VALUES ('env-3')")
    res = await demo.until(lambda: demo.client.result("environment", "env-3"), "env-3 to end")
    assert res.output == "wiped", res
    await demo.until(lambda: sent("cloud.wipe", "env-3"), "env-3's wipe")
    await demo.until(lambda: sent("cloud.clear_limits", "env-3"), "env-3's limits to be cleared")
    demo.say("   wiped at once; the ending run maintained no limits, so they were cleared")


if __name__ == "__main__":
    main(run)
