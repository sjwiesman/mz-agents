"""Verify evidence against invocation-local capabilities before appending a batch."""

from dataclasses import dataclass, field
from uuid import uuid4

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import App, Function, encode


def node_key(owner: str, fn: str, args: str) -> str:
    # Scope the exact JSON arguments to an immutable deployment and one owner.
    return f"{len(owner)}:{owner}{fn}:{args}"


@dataclass
class Proof:
    fn: str
    args: str
    result: str | None
    eid: str = field(default_factory=lambda: uuid4().hex)
    reads: list[tuple[int, str, str, str | None, bool]] = field(default_factory=list)
    children: dict[int, str] = field(default_factory=dict)


class Ledger:
    def __init__(self, app: App, invoke: pb.Invoke):
        self.app, self.invoke = app, invoke
        self.allowed = {invoke.fn}
        self.reads: dict[str, tuple[pb.Fetch, pb.Values]] = {}
        self.cached: dict[str, tuple[str, str]] = {}
        self.misses: set[tuple[str, str, str]] = set()

    def function(self, name: str) -> Function:
        if name not in self.allowed:
            raise ProtocolError("unreachable callable")
        return self.app.functions[name]

    def check_fetch(self, fetch: pb.Fetch) -> None:
        if fetch.source not in self.function(fetch.fn).inputs():
            raise ProtocolError("unauthorized source")

    def supply(self, fetch: pb.Fetch, payload: str | None, blocked: bool) -> pb.Values:
        self.check_fetch(fetch)
        values = pb.Values(handle=uuid4().hex, blocked=blocked)
        if payload is not None and not blocked:
            values.payload = payload
        self.reads[values.handle] = (fetch, values)
        return values

    def check_lookup(self, lookup: pb.Lookup) -> str:
        caller = self.function(lookup.caller)
        fn = self.app.functions.get(lookup.fn)
        if fn is None or fn not in caller.calls:
            raise ProtocolError("unauthorized child")
        args = fn.arguments(lookup.args)
        if encode(fn.args, args) != lookup.args:
            raise ProtocolError("noncanonical arguments")
        return node_key(self.invoke.owner, lookup.fn, lookup.args)

    def found(self, lookup: pb.Lookup, hit: tuple | None) -> pb.Found:
        self.check_lookup(lookup)
        if hit is None:
            self.allowed.add(lookup.fn)
            self.misses.add((lookup.caller, lookup.fn, lookup.args))
            return pb.Found()
        eid, result = hit
        handle = uuid4().hex
        self.cached[handle] = (lookup.caller, eid)
        return pb.Found(handle=handle, result=result)

    def verify(self, result: pb.RoundResult) -> list[Proof]:
        if not result.nodes:
            raise ProtocolError("missing result")
        proofs: list[Proof] = []
        referenced: set[int] = set()
        for trace in result.nodes:
            fn = self.function(trace.fn)
            value = trace.result if trace.HasField("result") else None
            proof = Proof(trace.fn, trace.args, value)
            blocked = False
            for pos, slot in enumerate(trace.slots):
                if blocked:
                    raise ProtocolError("continued after blocked dependency")
                match slot.WhichOneof("use"):
                    case "read":
                        if slot.read not in self.reads:
                            raise ProtocolError("unknown read")
                        fetch, values = self.reads[slot.read]
                        if fetch.fn != fn.name:
                            raise ProtocolError("read outside function")
                        blocked = values.blocked
                        expected = values.payload if values.HasField("payload") else None
                        proof.reads.append((pos, fetch.source, fetch.key, expected, blocked))
                    case "cached":
                        if slot.cached not in self.cached or self.cached[slot.cached][0] != fn.name:
                            raise ProtocolError("unauthorized child handle")
                        proof.children[pos] = self.cached[slot.cached][1]
                    case "local":
                        if slot.local >= len(proofs):
                            raise ProtocolError("forward or cyclic reference")
                        child = proofs[slot.local]
                        if (fn.name, child.fn, child.args) not in self.misses:
                            raise ProtocolError("unrequested child")
                        referenced.add(slot.local)
                        proof.children[pos] = child.eid
                        blocked = child.result is None
                    case _:
                        raise ProtocolError("empty slot")
            if blocked != (value is None):
                raise ProtocolError("invalid blocked result")
            if value is not None:
                typed = fn.result.validate_json(value, strict=True)
                if encode(fn.result, typed) != value:
                    raise ProtocolError("noncanonical result")
            proofs.append(proof)
        root = proofs[-1]
        if (root.fn, root.args) != (self.invoke.fn, self.invoke.args) or len(referenced) != len(proofs) - 1:
            raise ProtocolError("unbound result")
        driver = self.function(root.fn).driver
        if driver:
            root.reads.append((-1, driver.name, self.invoke.owner.split(":", 1)[1], root.args, False))
        return proofs
