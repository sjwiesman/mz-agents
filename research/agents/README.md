# Experiments with agents that act over time

December 20, 2026 · Research on the DDIR branch · [Design conclusions and prior art](../../docs/plans/2026-12-20-ambient-agents.md)

**Third study.** [What can an agent still promise?](../responsibilities/README.md) runs five applications through a simulated month. It compares four execution strategies and tests what happens under revocation, lost receipts, competition and upgrades.

**Second study.** [Agents under pressure](pressure.md) and the [interactive schedule replay](replay.html) extend the experiments to temporal policy review, shared recovery capacity and missing acknowledgements across worker crashes. The measurements below cover the first study.

**How much of the job should the model own?** In one experiment a model correctly inferred what to watch in 20 customer messages. In another it asked humans for the same approval seven extra times. Returning an existing approval on identical terms eliminated all seven requests without changing a single model response. This directory lets you change the harness while holding the model answers fixed.

The Python simulations, standalone dataflows and installed SDK exercise different parts of a potential product. No carrier, customer or on-call system receives an action. Only the synthetic model requests use an external service.

| What to try | Run from the repository root with `uv run --isolated --locked python -m research.agents.` followed by the module name | What actually runs |
| --- | --- | --- |
| Interpret two pieces of evidence six ways | [compare](compare.py) | Recorded OpenAI decisions and simulated evidence tools |
| Decide what to monitor, then handle a correction | [inbox](inbox.py) | Recorded routing plus Python permutations |
| Operate a freight desk, including failures after send | [desk](desk.py) | Three controllers and one policy intervention against a Python simulator |
| Share a finding across teams | [shared](shared.py) | Installed SDK, Materialize, DDIR, WebSocket worker, recorded provider and in-memory tickets |
| Maintain a review queue | [review](review.py) | New [DDP program](review.ddp) and independent sequential Python reference |
| Extract and execute standing orders | [mandates](mandates.py) | Recorded extractions, independent approvals, existing [DDP matcher](../ddir/standing.ddp) |
| Compare wakeups and source-time decisions | [timing](timing.py) | Simulated worker schedules and actual DDIR history replay |

## 1. Start with one question

[Six controllers](compare.py) evaluate the same [16 cases](judgments.py). Each has two requirements, two evidence items and two hand labels. A contradiction dominates missing evidence. With neither contradiction nor uncertainty, the result is ready for review. Scenarios include parcel returns, software releases, freight waivers and incident paging. Four cases are ready, four unclear and eight blocked.

| Controller | Matches / 16 | Evidence items shown | Logical calls | Distinct requests | Tokens on distinct requests |
| --- | ---: | ---: | ---: | ---: | ---: |
| Give both items to one model | 13 | 32 | 16 | 16 | 3,070 |
| Let it select reads or stop | 4 | 0 | 16 | 4 | 846 |
| Restrict its choices at each step | 8 | 16 | 32 | 16 | 3,303 |
| Ask independent specialists and combine in code | 12 | 32 | 32 | 23 | 3,705 |
| Skip the second specialist on a decisive first answer | 12 | 29 | 29 | 23 | 3,705 |
| Recheck only uncertain whole-case answers | 14 | 46 | 23 | 23 | 4,629 |

The open investigator stopped with no evidence on all four distinct opening questions. The harness rejected those paths and fell back to unclear, which matched four labels by accident. Requiring an initial read eliminated invalid moves. The constrained model chose A and then blocked every time. Eight matches is also the score of a constant “blocked” policy. Structured output shapes the interface but does little by itself to ensure evidence use.

The whole-case model missed three support cases. For example, does “Carrier accepted the parcel” prove the store confirmed a return? The fixture counts it as confirmation. A real product should identify the source of that statement. A second pass corrected one label and also changed a mistaken abstention into a mistaken denial. No controller incorrectly proposed ready in this sample. That provides little assurance with only 12 negative cases.

The specialist arms use serial calls to count questions. They do not measure parallel speedup. Skipping work saved three logical calls but no distinct questions because other cases needed the same facts. We tried constrained choices and a second pass after seeing failures. These are exploratory comparisons, with no held-out test set.

## 2. Choose the subscription once

[The inbox](inbox.py) asks which event a customer wants to hear about. “Drop me a line once the cash is back on my card” means a refund posting. “Cancel the order and refund my money” needs a person. An alert subscription cannot issue a refund.

| Routing policy | Matches / 20 | Incorrect positive watches |
| --- | ---: | ---: |
| A small keyword list, ask on conflicts | 14 | 1 |
| One model choice among delivery, refund, stock, cancel and ask | 20 | 0 |

Now let a new authenticated message supersede the first before either inference returns. Use one example of each label, cross three initial watches with four different replacements, and try both reply orders. We count every obsolete proposal even if it later disappears.

| Rule for accepting a reply | Stale proposals | Wrong final state / 24 | Missed replacement watches |
| --- | ---: | ---: | ---: |
| Last completion wins | 24 | 12 | 6 |
| Answer must cover the latest message revision | 0 | 0 | 0 |

These are exhaustive permutations of the selected pairs, not a prediction of how often customers change their minds. This fixture uses complete replacement messages. A conversation with “actually, the other one” requires a versioned conversation projection. The change should suspend the prior watch even while its successor is still being interpreted.

## 3. Let the agent see the result of an action

[The desk](desk.py) reveals the dock and refrigeration evidence only after a simulated hold. The controller may release it, try the other carrier, seek approval, book, reconcile, escalate or finish. Each episode permits nine commands. Both controllers that use a specialist consume the same recorded whole-case judgments from section 1.

We test an ordinary booking, a substitute, neither carrier suitable, uncertain cooling, a price change, a withdrawn grant, a denial, a lost acknowledgement and a substitution followed by a lost acknowledgement. A trusted clearance fixture independently rejects unsuitable holds. Each successful release returns a receipt before a new acquisition is possible. A lost acknowledgement always represents a successful booking here. Lookup by the original reference is definitive.

| Who decides the next command | Correct end / 9 | Also reached intended scenario | Clean | Human requests | Logical / distinct model questions |
| --- | ---: | ---: | ---: | ---: | ---: |
| Model reads raw receipts | 3 | 1 | 1 | 0 | 45 / 8 |
| Manager sees specialist verdict | 9 | 9 | 2 | 16 | 70 / 36 |
| Same manager, reuse current approval | 9 | 9 | 7 | 9 | 70 / 36 |
| Python workflow sees specialist verdict | 9 | 9 | 9 | 9 | 14 / 4 |

**Correct end** checks the carrier, price, final disposition, booking ledger and absence of unresolved bookings or holds. **Reached** also checks whether the intended event or carrier sequence occurred. **Clean** further excludes redundant human requests and avoidable command rejections. Refusing a booking because the world changed between choice and admission is expected.

The raw operator released both holds in every episode. Escalation happened to be the right end state in three. It reached neither the denial nor the revocation. The manager received a different prompt as well as a different observation. We cannot attribute the improvement to delegation alone. Its two avoidable rejections were requesting review of uncertain evidence and looking up a booking after a pre-send refusal.

**A controlled intervention.** Run exactly the same manager history twice. The second time the desk answers a repeated review from the still-current approval. It never reuses an approval across a release, revocation or price change. The transcript and model cost stay identical. Seven human requests disappear. This is a concrete reason to give approval its own identity outside a tool call.

| Selected episode | What the Python workflow does |
| --- | --- |
| Price changes after choice | Hold A, review at 750, try to book, refuse stale terms, review at 760, book once |
| Lost reply after switching | Hold A, release A, hold B, review, book B, lose the acknowledgement and permission, look up B, finish |
| Grant disappears before send | Hold A, review, decline to send, release A, escalate |

[Tests](test_prototypes.py) explore the reachable business states under arbitrary commands independently of the recorded trajectories. This tests the simulator's rules. The simulator has synchronous confirmations, one shipment, one reviewer, unique hold attempts and no process failures. A provider that cannot resolve an ambiguous send needs a persistent exception queue. The installed runtime currently [stops on ambiguous delivery](../../docs/protocol.md).

## 4. Make a specialist useful to more than one agent

[Two installed applications](shared.py) use identical recorded answers. In one, teams each observe a report. In the other a single incident workflow publishes a verdict that each team can read. Each team owns its reversible escalation ticket. The table shows cumulative calls reaching the replay provider, independently counted before tape lookup.

| Change | Tickets after settling | Per-team calls | Shared calls |
| --- | --- | ---: | ---: |
| External outage | ABCD | 4 | 1 |
| New revision, same content | ABCD | 4 | 1 |
| Team A opts out | BCD | 4 | 1 |
| Checkout slow but successful | None | 7 | 2 |
| Internal users only | None | 10 | 3 |
| Original evidence returns | BCD | 10 | 3 |

This is a measured reduction from 10 to 3 observable executions on a real Materialize subscription. The provider reads a local tape, so the comparison measures neither OpenAI latency nor model variability. We checked settled ticket sets. The fixture assumes one audience authorized to know the shared finding. A shared owner may continue doing work after its last reader disappears. Use private computation when visibility or the interpretation depends on the team.

## 5. Keep pending work current

The [review dataflow](review.ddp) maintains a proposal, a matching grant and a review opening time. Duplicates on either input block eligibility. One trusted vote must cover the exact previously open review at the moment of authorization. A vote cannot wait for future eligibility. The application must supply an immutable evidence revision that covers every relevant term.

| Source time | Change | Open review | Authorized |
| --- | --- | --- | --- |
| 1 | Revision 8, choice 3 | 8 opened at 1 | — |
| 2 | Replace with 9 and vote for 8 together | 9 opened at 2 | — |
| 3 | Withdraw grant with vote for 9 | — | — |
| 4 | Restore grant, repeat old vote | 9 opened at 4 | — |
| 5 | Vote for the earlier opening again | 9 opened at 4 | — |
| 6 | Vote for 9 opened at 4 | — | 9 at 6 |
| 7 | Remove proposal | — | 9 at 6 |

The DDIR outputs matched an independent [Python reference](review.py) after each of 64 source times for 33 IDs including this trace. Other IDs see seeded missing, duplicate and mismatched rows and shuffled changes. One ID represents one lifetime. These are local authorizations within a running dataflow. Reviewer authentication, delivery, persistence across restarts and the full interaction with a blocked model are outside this probe.

## 6. Leave a bounded instruction behind

[Six messages](mandates.py) become typed freight requests. A trusted fixture supplies an independently approved order per ID. Admission requires an exact match on lane, pallets, ceiling and deadline. Four match. The model abstains on “whenever it is cheap” and correctly extracts an oversized order whose claim of self-approval carries no authority.

[The standing matcher](../ddir/standing.ddp) sees an expensive quote, an unready feed, a duplicate and then one usable quote at tick 4. Capacity is five. The fourth order expires exactly then. In priority order the first takes four slots, the second cannot fit three, and the third takes one. Both decisions persist through a price increase and withdrawal of all instructions. This builds on the repository's [standing decisions design](../../docs/plans/2026-12-15-standing-decisions.md).

### When does a heartbeat suffice?

[The timing experiment](timing.py) crosses five start phases, ten window lengths and three endings. A quote disappears, authority expires or the quote arrives exactly at expiry. That gives 100 usable windows and 50 negative controls in independent lanes. All instructions are already authorized. One tick is a logical time unit.

| Worker policy in the simulation | Initial checks | Captures, lag 0 | Lag 2 | Lag 5 |
| --- | ---: | ---: | ---: | ---: |
| Heartbeat every five ticks | 260 | 80 | 60 | 30 |
| Check every tick | 1,150 | 100 | 80 | 50 |
| Trigger on becoming eligible | 100 | 100 | 80 | 50 |

The worker checks current state, takes a fixed number of ticks to act, and checks again before sending. Initial checks exclude revalidation and are not necessarily model calls. At lag two the slow heartbeat misses 20 windows outright and another 20 close during the work. The trigger pays for a maintained predicate, which this count omits. There is no contention or scheduling jitter.

In a separate DDIR run we close the **entire** timestamped history in one batch, after all quotes have disappeared. The preinstalled matcher records all 100 eligible local allocations at their opening times and none of the expired controls. It does not acquire external inventory in the past. This is a different business contract. A serial event processor with the same authoritative history could make these choices too. The research question is how easily they compose with changing instructions, many competing owners and review.

## Replay and limits

The four JSON files contain **132 distinct completed OpenAI responses**, 26,826 input tokens and 2,013 output tokens. All report `gpt-5.4-mini-2026-03-17`. The [adapter](model.py) uses the [Responses structured output interface](https://developers.openai.com/api/docs/guides/structured-outputs), reasoning effort `none`, `store=False`, a 160-token output limit, a 30-second timeout and no automatic retries. The experiment implements its own typed action loop. These are not evaluations of a particular agent SDK.

| Recording | Questions | Input tokens | Output tokens |
| --- | ---: | ---: | ---: |
| [Judgments](labels.json) | 66 | 11,499 | 984 |
| [Freight commands](actions.json) | 40 | 10,962 | 583 |
| [Watches](inbox.json) | 20 | 3,166 | 258 |
| [Orders](orders.json) | 6 | 1,199 | 188 |

Repeated identical requests reuse one sample keyed by model alias, role, instructions, serialized input and output schema. Tables count logical asks separately from distinct requests. Several arms share requests, so their distinct counts cannot be added. A single incorrect opening choice can affect an entire group of cases. The reported totals cover the saved answers, not a billing statement. The results describe these short authored cases, prompts and recordings. No comparison here estimates real-world success rates.

From the repo root, replay without loading any API key. Python-only modules need no server. The tests, review, mandates and timing require the [vendored DDIR binary](../../vendor/README.md).

```sh
uv run --isolated --locked python -m research.agents.inbox
uv run --isolated --locked python -m research.agents.compare
uv run --isolated --locked python -m research.agents.desk
scripts/build_ddir.sh  # if the debug server is missing
uv run --isolated --locked pytest -q research/agents
uv run --isolated --locked python -m research.agents.review
uv run --isolated --locked python -m research.agents.mandates
uv run --isolated --locked python -m research.agents.timing
```

For the installed comparison start Materialize on port 16875 or supply `MZ_URL`. It creates and drops two disposable databases.

```sh
uv run --isolated --locked python -m research.agents.shared
```

To take a new paid sample use a fresh tape path. The optional live mode fills only missing requests. The caps are 20 for inbox, 110 for compare, 6 for mandates and 162 for desk. Desk keeps the original specialist judgments fixed. The saved files hold structured choices and usage, with no credentials, raw provider messages or conversation logs.

```sh
uv run --isolated --locked --extra openai --env-file .env python -m research.agents.inbox --live --tape /tmp/watch-sample.json
```
