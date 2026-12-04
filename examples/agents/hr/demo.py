"""Contextual security for an HR assistant, narrated and checked: a manager sees pay through the
organization tree, a reorganization takes it away mid-conversation, a request is withdrawn when its
grant goes while it waits for approval, and a change is held at the gate when its grant goes after.

python -m examples.agents.hr.demo [--keep]
"""

from __future__ import annotations

import asyncio
import json

from examples.agents.hr import app
from examples.harness import Demo, main, running_demo
from mz_workflows.agents._policy import WITHDRAWN

WAIT = 120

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
GRANT = "INSERT INTO hr.domain_security_policy VALUES ('Worker Data: Compensation', 'HR Partners', 'Modify')"


def reply(conversation: str, turn: int) -> str | None:
    return next((m["text"] for m in app.OUTBOX if (m["conversation"], m["turn"]) == (conversation, turn)), None)


async def say(demo: Demo, conversation: str, text: str, turn: int) -> str:
    demo.say(f"\n   {conversation.removeprefix('conv-')}: {text}")
    demo.client.send("hr_assistant", conversation, "message", {"text": text})
    answer = await demo.until(
        lambda: reply(conversation, turn), f"the reply to {conversation} turn {turn}", timeout=WAIT
    )
    demo.say(f"   assistant: {answer}")
    return answer


def shown_to_model(since: int) -> str:
    return json.dumps([r["messages"] for r in app.PROMPTS[since:]])


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for record in (app.OUTBOX, app.APPLIED, app.PROMPTS):
        record.clear()
    async with running_demo("agent_hr", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.client.start("hr_assistant", "conv-maria", {"user_name": "maria"})
        demo.client.start("hr_assistant", "conv-pat", {"user_name": "pat"})

        demo.say("1. Maria manages Sales. Ana works in Sales EMEA, an organization under it")
        answer = await say(demo, "conv-maria", "What does Ana earn?", 0)
        assert answer == "Ana earns 98000 EUR."
        demo.say("   the recursive view puts Sales EMEA under Sales, and the Managers group covers subordinates")

        demo.say("\n2. Bo works in Engineering, which is not under Sales")
        mark = len(app.PROMPTS)
        answer = await say(demo, "conv-maria", "And what does Bo earn?", 1)
        assert answer == "I can't share compensation for Bo." and "151000" not in shown_to_model(mark)
        demo.say("   the model asked, and was told 'no such row'. The row was not read")

        demo.say("\n3. Maria may view pay, not change it")
        answer = await say(demo, "conv-maria", "Set Ana's salary to 105000", 2)
        assert "not permitted" in answer and not demo.client.approvals("comp") and not app.APPLIED
        demo.say("   the Managers group has View on compensation and no Modify: nobody was asked to approve")

        demo.say("\n4. A reorganization: Sales EMEA now reports to the company, not to Sales")
        demo.sql("UPDATE hr.supervisory_organization SET superior_org_id = 'co' WHERE org_id = 'sales-emea'")
        await demo.until(
            lambda: (
                not demo.query(
                    "SELECT 1 FROM hr.worker_authorization WHERE user_name = 'maria' AND worker_id = 'w-ana'"
                )
            ),
            "the access list to follow",
        )
        mark = len(app.PROMPTS)
        answer = await say(demo, "conv-maria", "Remind me what Ana earns", 3)
        shown = shown_to_model(mark)
        assert answer == "I can't share compensation for Ana.", answer
        assert "98000" not in shown and WITHDRAWN in shown
        demo.say("   one UPDATE moved an organization. The access list followed, and so did the conversation:")
        demo.say("   Ana's pay and the answer that quoted it were withdrawn from what the model is shown,")
        demo.say("   so it could not repeat them, and its new lookup found no row")
        demo.say("   The reply sent in step 1 stays sent: nothing takes back what Maria read")

        demo.say("\n5. Pat is an HR partner for the company, with Modify on compensation")
        answer = await say(demo, "conv-pat", "What does Bo earn?", 0)
        assert answer == "Bo earns 151000 USD."
        demo.say("\n   pat: Set Ana's salary to 105000")
        demo.client.send("hr_assistant", "conv-pat", "message", {"text": "Set Ana's salary to 105000"})
        (request,) = await demo.until(lambda: demo.client.approvals("comp"), "the change to wait for a person")
        assert request.show["args"]["requested_by"] == "pat"
        assert request.show["chosen_by_model"] == ["salary", "worker_id"]
        demo.say("   Pat holds Modify, so the change is asked for, and waits for the comp team to approve it")

        demo.say("\n6. While it waits for approval, HR partners lose Modify on compensation")
        demo.sql(REVOKE)
        answer = await demo.until(lambda: reply("conv-pat", 1), "the reply to pat's request")
        demo.say(f"   assistant: {answer}")
        assert "not permitted" in answer and not demo.client.approvals("comp") and not app.APPLIED
        demo.say("   the grant the request was made under is a row the body read. When it went, the body ran")
        demo.say("   again: the request left the reviewers' queue, and the model was told it is not permitted")

        demo.say("\n7. The policy is restored, Pat asks again, and the comp team approves")
        demo.sql(GRANT)
        demo.say("\n   pat: Set Ana's salary to 106000")
        demo.client.send("hr_assistant", "conv-pat", "message", {"text": "Set Ana's salary to 106000"})
        (request,) = await demo.until(lambda: demo.client.approvals("comp"), "the change to wait for a person")
        demo.client.respond(request, "approved", approver="comp-team", shown=request.show)
        answer = await demo.until(lambda: reply("conv-pat", 2), "the reply to pat's second request")
        demo.say(f"   assistant: {answer}")
        sealed = "SELECT 1 FROM seal_state WHERE case_id = 'conv-pat' AND scope = 'each:turns:2' AND state = 'sealed'"
        await demo.until(lambda: demo.query(sealed), "the turn to be sealed")
        demo.say("   the turn is over and fixed. The change waits out its settle window at the gate")

        demo.say("\n8. Before it is sent, HR partners lose Modify again")
        demo.sql(REVOKE)
        await asyncio.sleep((app.SETTLE.total_seconds() + 6) / time_scale)
        assert not app.APPLIED, app.APPLIED
        why = demo.query("SELECT why FROM held WHERE action = 'hr.set_salary'")
        assert why and all("hold_while" in w for (w,) in why), why
        demo.say(f"   the settle window is over and nothing was sent. The gate says why: {why[0][0]!r}")
        demo.say("   A finished turn does not run again, so nothing withdrew the change. The policy is checked")
        demo.say("   once more where the effect would be sent, and that check follows the policy too")

        demo.say("\n9. The policy is restored")
        demo.sql(GRANT)
        await demo.until(lambda: app.APPLIED, "the change to be sent", timeout=WAIT)
        assert app.APPLIED == [{"worker_id": "w-ana", "salary": 106000, "requested_by": "pat"}]
        demo.say(f"   the gate check ran again and let it go: {app.APPLIED[0]}")
        demo.say(
            f"\nmodel turns: {len(app.PROMPTS)}; replies: {len(app.OUTBOX)}; salary changes applied: {len(app.APPLIED)}"
        )


if __name__ == "__main__":
    main(run)
