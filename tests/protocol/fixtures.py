"""Stable binary frames for the assignment-scoped fact stream."""

from pathlib import Path

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import LEAVE, VERSION, reply
from mz_workflows_contracts.rules_pb2 import Add, Amount, Balance, Check, Rule, Rules, Take, Term

OUT = Path(__file__).with_name("frames.txt")
ONE = Amount(constant=1)


def frames() -> str:
    pin = pb.Frame(
        assignment=pb.AssignmentId(slot=1, epoch=42),
        invoke=pb.Invoke(owner="review:i", fn="review", args='{"qty":10}'),
    )
    declaration = pb.Declaration(kind="maintain", promote_after_ms=90000, action="hold", payload='"i"')
    act = pb.Frame(
        id="attempt",
        assignment=pin.assignment,
        act=pb.Act(operation="op", owner="review:i", action="hold", key="i", target='"i"'),
    )
    query = pb.Query(name="price", args='["vendor"]')
    take = Take(pool="seats", key="west", units=Amount(constant=2), otherwise=[Add(counter="lost", key="i", units=ONE)])
    left = Term(times=-1, left=Balance(name="seats", key="west"))
    check = Check(amount=Amount(constant=1, terms=[left]), on_failure=Check.WAIT)
    ruled = pb.Declaration(action="hold", payload='"i"', kind="commit", rules=Rules(rules=[Rule(check=check)]))
    # A policy that yields nothing still sends its rules.
    asked = pb.Query(name="price", args='["vendor"]', rules=Rules())

    def batch(*facts, first=1):
        return reply(pin, batch=pb.Batch(first=first, facts=facts))

    cases = {
        "hello": pb.Frame(hello=pb.Hello(manifest="app", version=VERSION)).SerializeToString(),
        "leave": LEAVE,
        "invoke": pin.SerializeToString(),
        "read": batch(pb.Fact(fetch=pb.Fetch(fn="review", source="orders", key="i"))),
        "missing": reply(pin, values=pb.Values(read_id=1)),
        "blocked": reply(pin, values=pb.Values(read_id=1, blocked=True)),
        "null": reply(pin, values=pb.Values(read_id=1, payload="null")),
        "repeat": batch(pb.Fact(reread=1), first=2),
        "call": batch(pb.Fact(lookup=pb.Lookup(caller="review", fn="cost", args="[1]"))),
        "reference": reply(pin, found=pb.Found(reference=pb.Reference(position=0, occurrence="1"), result="4")),
        "step": batch(pb.Fact(lookup=pb.Lookup(caller="review", fn="cost", args="[1]", step=True))),
        "gap": batch(pb.Fact(end=pb.End(gap=True))),
        "pending": batch(
            pb.Fact(
                end=pb.End(
                    final=pb.Final(
                        result="true",
                        otherwise="false",
                        pending=pb.Until(
                            source="app.results", accept="ok", release={"expired": "false"}, timeout_ms=4000
                        ),
                        deadline_ms=43,
                        rules=Rules(rules=[Rule(take=take)]),
                    )
                )
            )
        ),
        "final": batch(pb.Fact(end=pb.End(final=pb.Final(result="false")))),
        "timer": batch(pb.Fact(end=pb.End(deadline_ms=43))),
        "declaration": batch(
            pb.Fact(declare=declaration), pb.Fact(fetch=pb.Fetch(fn="review", effects=[1], observations=[query]))
        ),
        "rules": batch(pb.Fact(declare=ruled), pb.Fact(fetch=pb.Fetch(fn="review", effects=[1], observations=[asked]))),
        "answers": reply(
            pin,
            values=pb.Values(answers=[pb.Answer(result="null", acquired=True)], observations=[pb.Answer()]),
        ),
        "compensate": batch(pb.Fact(compensate=1), first=3),
        "suspended": batch(pb.Fact(end=pb.End(suspended=True)), first=3),
        "finish": reply(pin, finish=pb.Finish(count=3)),
        "act": act.SerializeToString(),
        "observe": pb.Frame(
            id="attempt", assignment=pin.assignment, observe=pb.Observe(query=query)
        ).SerializeToString(),
        "measured": reply(act, outcome=pb.Outcome(result="null", usage=2)),
        "retryable": reply(act, outcome=pb.Outcome(retryable="busy")),
        "refusal": reply(act, outcome=pb.Outcome(refusal="denied")),
        "unknown": reply(act, outcome=pb.Outcome(unknown="no answer within 10 seconds")),
    }
    return "".join(f"{name} {data.hex()}\n" for name, data in cases.items())


if __name__ == "__main__":
    OUT.write_text(frames())
