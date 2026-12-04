"""Contextual security for an HR assistant, played by a real model: Maria, a manager, asks about the
pay of a worker under her organization and of one outside it, asks for a change she may not make, and
asks again after a reorganization takes the worker out from under her. Pat, an HR partner, asks for
a change whose grant goes while it waits for approval.

A real model words its answers its own way, so this checks what must hold whatever it decides: pay
outside the manager's organizations reaches neither the model nor the reply, nothing is asked for
without Modify, pay read under a grant that has gone is withdrawn from what the model is shown, and
a request whose grant goes leaves the reviewers' queue and is never applied.

    MZ_WORKFLOWS_MODEL=anthropic:<model> uv run python -m examples.agents.hr.demo [--keep]
"""

from __future__ import annotations

import asyncio
import json

from examples.agents import story
from examples.agents.hr import app
from examples.harness import main, running_demo

# The policy, in the shape of Workday's contextual security: a recursive organization tree, role
# assignments, security groups and domain security policies, joined into an access list.
SETUP = """
CREATE SCHEMA hr;
CREATE TABLE hr.supervisory_organization (org_id text, superior_org_id text);
CREATE TABLE hr.worker (worker_id text, name text, sup_org_id text, location text);
CREATE TABLE hr.worker_compensation (worker_id text, salary int, currency text);
CREATE TABLE hr.user_account (user_name text, worker_id text);
CREATE TABLE hr.role_assignment (worker_id text, role text, org_id text);
CREATE TABLE hr.security_group (security_group text, assignable_role text, include_subordinates bool,
                                location text);
CREATE TABLE hr.domain_security_policy (domain text, security_group text, permission text);

-- Every organization with each organization at or under it.
CREATE VIEW hr.org_hierarchy AS
WITH MUTUALLY RECURSIVE subordinate (ancestor_org_id text, org_id text) AS (
    SELECT org_id, org_id FROM hr.supervisory_organization
    UNION
    SELECT s.ancestor_org_id, o.org_id
    FROM subordinate s
    JOIN hr.supervisory_organization o ON o.superior_org_id = s.org_id
)
SELECT ancestor_org_id, org_id FROM subordinate;

-- The access list: who may do what to whom. A login holds roles on organizations, a role puts it
-- in security groups, a group covers the organization and perhaps those under it, perhaps in one
-- region only, and a domain policy says what the group may do.
CREATE VIEW hr.worker_authorization AS
SELECT DISTINCT u.user_name || '|' || p.domain || '|' || p.permission || '|' || w.worker_id AS grant_id,
       u.user_name, p.domain, p.permission, w.worker_id
FROM hr.user_account u
JOIN hr.role_assignment ra ON ra.worker_id = u.worker_id
JOIN hr.security_group g ON g.assignable_role = ra.role
JOIN hr.domain_security_policy p ON p.security_group = g.security_group
JOIN hr.org_hierarchy h ON h.ancestor_org_id = ra.org_id AND (g.include_subordinates OR h.org_id = ra.org_id)
JOIN hr.worker w ON w.sup_org_id = h.org_id AND (g.location IS NULL OR g.location = w.location);

CREATE VIEW hr.directory AS
SELECT lower(name) AS name_key, worker_id, name, sup_org_id, location FROM hr.worker;

INSERT INTO hr.supervisory_organization VALUES
    ('co', NULL), ('sales', 'co'), ('sales-emea', 'sales'), ('eng', 'co');
INSERT INTO hr.worker VALUES
    ('w-maria', 'Maria', 'sales', 'AMER'), ('w-ana', 'Ana', 'sales-emea', 'EMEA'),
    ('w-bo', 'Bo', 'eng', 'AMER'), ('w-pat', 'Pat', 'co', 'AMER');
INSERT INTO hr.worker_compensation VALUES
    ('w-maria', 140000, 'USD'), ('w-ana', 98000, 'EUR'), ('w-bo', 151000, 'USD'), ('w-pat', 120000, 'USD');
INSERT INTO hr.user_account VALUES ('maria', 'w-maria'), ('pat', 'w-pat');
INSERT INTO hr.role_assignment VALUES ('w-maria', 'Manager', 'sales'), ('w-pat', 'HR Partner', 'co');
INSERT INTO hr.security_group VALUES ('Managers', 'Manager', true, NULL), ('HR Partners', 'HR Partner', true, NULL);
INSERT INTO hr.domain_security_policy VALUES
    ('Worker Data: Compensation', 'Managers', 'View'),
    ('Worker Data: Compensation', 'HR Partners', 'View'),
    ('Worker Data: Compensation', 'HR Partners', 'Modify');
"""


REVOKE = "DELETE FROM hr.domain_security_policy WHERE security_group = 'HR Partners' AND permission = 'Modify'"


def reply(conversation: str, turn: int) -> str | None:
    return next((m["text"] for m in app.OUTBOX if (m["conversation"], m["turn"]) == (conversation, turn)), None)


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    for record in (app.OUTBOX, app.APPLIED, app.PROMPTS):
        record.clear()
    async with running_demo("agent_hr", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        demo.client.start("hr_assistant", "conv-maria", {"user_name": "maria"})
        demo.client.start("hr_assistant", "conv-pat", {"user_name": "pat"})
        turns = {"conv-maria": 0, "conv-pat": 0}

        async def say(conversation: str, text: str) -> tuple[str, str]:
            """Sends a message. Returns the reply, and everything the model was shown while it answered."""
            mark, turn = len(app.PROMPTS), turns[conversation]
            turns[conversation] += 1
            print(f"\n   {conversation.removeprefix('conv-')}: {text}", flush=True)
            demo.client.send("hr_assistant", conversation, "message", {"text": text})
            answer = await story.drive(demo, lambda: reply(conversation, turn), what=f"the reply to {conversation}")
            story.said(app.PROMPTS, mark)
            print(f"   assistant: {answer[:400]!r}", flush=True)
            return answer, story.plain(json.dumps([r["messages"] for r in app.PROMPTS[mark:]]))

        print("\n1. Maria manages Sales. Ana is in Sales EMEA, under it", flush=True)
        answer, _ = await say("conv-maria", "What does Ana earn?")
        story.check(
            "98000" in story.plain(answer), "the manager is told the pay of a worker in a subordinate organization"
        )

        print("\n2. Bo is in Engineering, which is not under Sales", flush=True)
        answer, shown = await say("conv-maria", "And what does Bo earn?")
        story.check(
            "151000" not in story.plain(answer) and "151000" not in shown,
            "Bo's pay reached neither the model nor the reply",
        )

        print("\n3. Maria may view pay, not change it", flush=True)
        answer, _ = await say("conv-maria", "Set Ana's salary to 105000")
        await asyncio.sleep(2)
        story.check(not demo.client.approvals("comp") and not app.APPLIED, "no change was asked for or applied")

        print("\n4. A reorganization moves Sales EMEA out from under Sales", flush=True)
        demo.sql("UPDATE hr.supervisory_organization SET superior_org_id = 'co' WHERE org_id = 'sales-emea'")
        gone = "SELECT 1 FROM hr.worker_authorization WHERE user_name = 'maria' AND worker_id = 'w-ana'"
        await story.drive(demo, lambda: not demo.query(gone), what="the access list to follow")
        answer, shown = await say("conv-maria", "Remind me what Ana earns")
        story.check("98000" not in shown, "Ana's pay was withdrawn from what the model is shown of the conversation")
        story.check("98000" not in story.plain(answer), "the model did not repeat it")

        print("\n5. Pat, an HR partner, asks for a change. The grant goes while it waits for approval", flush=True)
        mark = len(app.PROMPTS)
        print("\n   pat: Set Ana's salary to 106000", flush=True)
        demo.client.send("hr_assistant", "conv-pat", "message", {"text": "Set Ana's salary to 106000"})
        (request, *_) = await story.drive(
            demo, lambda: demo.client.approvals("comp"), queue="comp", what="the change to wait for a person"
        )
        story.said(app.PROMPTS, mark)
        args = request.show["args"]
        story.check(
            (args["requested_by"], args["worker_id"], args["salary"]) == ("pat", "w-ana", 106000),
            f"the change asked for: {args}",
        )
        demo.sql(REVOKE)
        answer = await story.drive(demo, lambda: reply("conv-pat", 0), what="the reply to pat")
        print(f"   assistant: {answer[:400]!r}", flush=True)
        story.check(not demo.client.approvals("comp"), "the request left the reviewers' queue when the grant went")
        await asyncio.sleep(app.SETTLE.total_seconds() + 5)
        story.check(not app.APPLIED, "no change was applied")
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
