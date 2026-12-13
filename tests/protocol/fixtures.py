"""Stable representative frames, including a missing key and a successful null."""

from pathlib import Path

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import reply

OUT = Path(__file__).with_name("frames.txt")


def frames() -> str:
    pin = pb.Frame(id="r", read_at="42", invoke=pb.Invoke(owner="review:i", fn="review", args='{"qty":10}'))
    cases = {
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
