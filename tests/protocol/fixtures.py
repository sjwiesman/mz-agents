"""Stable representative frames, including a missing key and a successful null."""

from pathlib import Path

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import reply

OUT = Path(__file__).with_name("frames.txt")


def frames() -> str:
    pin = pb.Frame(id="r", read_at="42", invoke=pb.Invoke(owner="review:i", fn="review", args='{"qty":10}'))
    declaration = pb.Declaration(kind="maintain", promote_after_ms=90000, action="hold", payload='"i"')
    act = pb.Frame(id="attempt", act=pb.Act(operation="op", owner="review:i", action="hold", key="i", target='"i"'))
    query = pb.Query(name="price", args='["vendor"]')
    span = pb.Lookup(caller="review", fn="$span", args='["review","page","scope","pages","0","10",1,0,1,"0"]')
    cases = {
        "pending": reply(
            pin,
            result=pb.RoundResult(
                nodes=[
                    pb.Trace(
                        fn="review",
                        args=pin.invoke.args,
                        result="true",
                        finalized=True,
                        otherwise="false",
                        review=pb.Review(
                            source="app.results", on_rejected="false", expires_after_ms=5000, on_expired="false"
                        ),
                    )
                ]
            ),
        ),
        "final": reply(
            pin,
            result=pb.RoundResult(nodes=[pb.Trace(fn="review", args=pin.invoke.args, result="false", finalized=True)]),
        ),
        "range": reply(pin, lookup=span),
        "cold": reply(pin, found=pb.Found(cold=True)),
        "gap": reply(
            pin,
            result=pb.RoundResult(
                nodes=[
                    pb.Trace(fn=span.fn, args=span.args, gap=True),
                    pb.Trace(fn="review", args=pin.invoke.args, slots=[pb.Slot(local=0)]),
                ]
            ),
        ),
        "step": reply(pin, lookup=pb.Lookup(caller="review", fn="match", args="[10]", step=True)),
        "propose": reply(
            pin,
            result=pb.RoundResult(
                nodes=[pb.Trace(fn="review", args=pin.invoke.args, slots=[pb.Slot(cached="c")], proposal="p")]
            ),
        ),
        "sealed": reply(
            pin,
            result=pb.RoundResult(
                nodes=[pb.Trace(fn="review", args=pin.invoke.args, slots=[pb.Slot(sealed="s")], result="false")]
            ),
        ),
        "questions": reply(pin, fetch=pb.Fetch(fn="review", observations=[query])),
        "observation": reply(pin, values=pb.Values(observations=[pb.Answer(handle="q", result="null")])),
        "observe": pb.Frame(
            id="attempt", observe=pb.Observe(query=query, fingerprint="f", generation=2)
        ).SerializeToString(),
        "measured": reply(act, outcome=pb.Outcome(result="null", usage=2)),
        "retryable": reply(act, outcome=pb.Outcome(retryable="busy")),
        "acquired": reply(
            pin, values=pb.Values(answers=[pb.Answer(handle="a", result="null", acquired_operation="op")])
        ),
        "requests": reply(pin, fetch=pb.Fetch(fn="review", effects=[declaration])),
        "answers": reply(pin, values=pb.Values(answers=[pb.Answer(handle="a", result="null"), pb.Answer(handle="b")])),
        "wait": reply(
            pin,
            result=pb.RoundResult(
                nodes=[pb.Trace(fn="review", args=pin.invoke.args, slots=[pb.Slot(declare=declaration)], waits=["b"])]
            ),
        ),
        "timer": reply(
            pin,
            result=pb.RoundResult(
                nodes=[
                    pb.Trace(fn="review", args=pin.invoke.args, slots=[pb.Slot(declare=declaration)], deadline_ms=43)
                ]
            ),
        ),
        "act": act.SerializeToString(),
        "receipt": reply(act, outcome=pb.Outcome(result="null")),
        "refusal": reply(act, outcome=pb.Outcome(refusal="denied")),
        "unknown": reply(act, outcome=pb.Outcome(unknown=True)),
        "hello": pb.Frame(hello=pb.Hello(manifest="build")).SerializeToString(),
        "invoke": pin.SerializeToString(),
        "fetch": reply(pin, fetch=pb.Fetch(fn="review", source="app.receipts", key="po")),
        "absent": reply(pin, values=pb.Values(handle="w")),
        "present-null": reply(pin, values=pb.Values(handle="w", payload="null")),
        "blocked": reply(pin, values=pb.Values(handle="w", blocked=True)),
        "lookup": reply(pin, lookup=pb.Lookup(caller="review", fn="match", args="[10]")),
        "found": reply(pin, found=pb.Found(handle="c", result="false")),
        "result": reply(
            pin,
            result=pb.RoundResult(
                nodes=[
                    pb.Trace(
                        fn="review",
                        args=pin.invoke.args,
                        result="false",
                        slots=[pb.Slot(read="w"), pb.Slot(cached="c")],
                    )
                ]
            ),
        ),
    }
    return "".join(f"{name} {data.hex()}\n" for name, data in cases.items())


if __name__ == "__main__":
    OUT.write_text(frames())
