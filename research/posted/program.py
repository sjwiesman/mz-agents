"""Let a pool follow a view that reports what is left.

The view already leaves out the sales that it knows about. Each sale names its order, so the engine
stops holding back exactly those units. This patches the text of the installed program for tests. See
docs/plans/2026-12-29-net-inventory.md.

    posted    (resource, account) -> units of this allocation that the view already leaves out
    unposted  (resource, account) -> units of a commit that the view has yet to leave out in full

Every allocation holds back max(0, units - posted). A commit is forgotten once that reaches zero, so the
source may then drop the posting. Pools with a price are left out.
"""

import asyncio

from mz_workflows_runtime.server import server
from tests.ddir.desk import PROBES, Desk
from tests.ddir.programs import INPUTS, PROGRAM


def patch(text: str, old: str, new: str) -> str:
    assert text.count(old) == 1, old
    return text.replace(old, new)


POSTED = PROGRAM

# ledger.ddp: what the view already reflects does not count as used.
POSTED = patch(
    POSTED,
    """let booked_open = booked + reconcile
""",
    """let booked_open = booked + reconcile + discharge
""",
)
POSTED = patch(
    POSTED,
    """let units_open = booked_open + (timed_open""",
    """let units_open = booked_open + credit_open + (timed_open""",
)
POSTED = patch(
    POSTED, """let lasting = booked_open | map(""", """let lasting = booked_open + credit_open | sum | map("""
)
POSTED = patch(
    POSTED,
    """let units_close = booked_close + (timed_close""",
    """let units_close = booked_close + credit_close + (timed_close""",
)

# allocations.ddp: legs net of postings.
POSTED = patch(
    POSTED,
    """-- 4. What comes back first?
--
-- An undo, a compensation""",
    """
let posted = input "posted" : ((Text, Text), int);
var unposted : ((Text, Text), int);
let done_unposted = unposted | join(posted, (k, (n, p)) -> (k, (n, p)))
    | filter((_, (n, p)) -> (p, n) ge) | map((k, (n, _)) -> (k, n));
let discharge = done_unposted | map(((_, a), n) -> ((a, ""), (0, n) sub)) | sum;
let unposted_open = unposted - done_unposted;
let hold_legs = allocated | filter((_, (_, rate, _)) -> (rate len, 0) eq) | map((r, (a, _, n)) -> ((r, a), n));
let credit_open = hold_legs + unposted_open | join(posted, ((_, a), (n, p)) -> ((a, ""), (0, (n, p) min) sub)) | sum;

let target_cover = target_legs | filter(((_, _, rate), _) -> (rate len, 0) eq)
    | map(((k : Applicant, a, _), n) -> ((k.resource, a), (k, n)))
    | join(posted, ((_, a), ((k, n), p)) -> ((k, a, ""), (0, (n, p) min) sub));
let prior_open = prior_legs | map((k, (a, rate, n)) -> ((k, a, rate), n)) | sum;
let prior_cover = prior_open | filter(((_, _, rate), _) -> (rate len, 0) eq)
    | map(((k : Applicant, a, _), n) -> ((k.resource, a), (k, n)))
    | join(posted, ((_, a), ((k, n), p)) -> ((k, a, ""), (0, (n, p) min) sub));
let prior_net = prior_open + prior_cover | sum;
let net_changes = leg_changes + target_cover + (prior_cover | map((k, n) -> (k, (0, n) sub))) | sum;
let net_by_resource = net_changes | map(((r, a, rate), n) -> (r, (a, rate, n)));

-- 4. What comes back first?
--
-- An undo, a compensation""",
)
POSTED = patch(POSTED, """let given_back = change_by_resource(r""", """let given_back = net_by_resource(r""")
POSTED = patch(POSTED, """let growing = leg_changes |""", """let growing = net_changes |""")
POSTED = patch(POSTED, """let by_price = change_by_resource(r, v)""", """let by_price = net_by_resource(r, v)""")
POSTED = patch(
    POSTED,
    """    | join(prior_legs | map((r, (a, rate, n)) -> ((r, a), (rate, n))), ((r, _)""",
    """    | join(prior_net | map(((r, a, rate), n) -> ((r, a), (rate, n))), ((r, _)""",
)
POSTED = patch(
    POSTED,
    """let resize_rules = conditions + credits + change_rules""",
    """let covers = conditions
    | filter((_, rule : Rule) -> ((rule.part, 1) eq, (rule.rate, rule.name) eq) all)
    | map((k, rule : Rule) -> ((k, rule.name), (rule.condition, rule.event, rule.units)))
    | join(target_cover | map(((k, a, _), n) -> ((k, a), n)), ((k, _), ((c, event, m), n)) ->
        (k, Rule { part = 0, condition = c, name = "", units = (m, n) mul, event, rate = "", lasts = 0 }));
let resize_rules = conditions + credits + covers + change_rules""",
)
POSTED = patch(
    POSTED,
    """set allocated = allocated - (allocated(r, leg) * local_wins(r, _) |- (r, leg))
    + (legs_by_resource(r, leg) * new_holds(r, _) |- (r, leg));""",
    """let allocated_close = allocated - (allocated(r, leg) * local_wins(r, _) |- (r, leg))
    + (legs_by_resource(r, leg) * new_holds(r, _) |- (r, leg));
set allocated = allocated_close;
let unposted_close = unposted_open + bought;
set unposted = unposted_close;
let credit_close = (allocated_close | filter((_, (_, rate, _)) -> (rate len, 0) eq)
        | map((r, (a, _, n)) -> ((r, a), n))) + unposted_close
    | join(posted, ((_, a), (n, p)) -> ((a, ""), (0, (n, p) min) sub)) | sum;""",
)
POSTED += """
output "unposted_now" = unposted_close;
output "used_now" = used_close;
"""


def drive(scenario, program: str = POSTED):
    async def run():
        async with server(program + PROBES, (*INPUTS, "posted")) as db:
            await scenario(Desk(db, 2))

    asyncio.run(run())
