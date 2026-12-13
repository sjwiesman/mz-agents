"""Verify evidence against invocation-local capabilities before appending a batch."""

from dataclasses import dataclass, field
from typing import NamedTuple
from uuid import uuid4

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.sdk.app import App, Function, encode


def node_key(owner: str, fn: str, args: str) -> str:
    # Scope the exact JSON arguments to an immutable deployment and one owner.
    return f"{len(owner)}:{owner}{fn}:{args}"


class Declaration(NamedTuple):
    pos: int
    resource: str
    kind: str
    action: str
    key: str
    payload: str
    awaited: bool = False


@dataclass
class Proof:
    fn: str
    args: str
    result: str | None
    eid: str = field(default_factory=lambda: uuid4().hex)
    reads: list[tuple[int, str, str, str | None, bool]] = field(default_factory=list)
    children: dict[int, str] = field(default_factory=dict)
    declarations: list[Declaration] = field(default_factory=list)
    receipts: list[tuple[int, str]] = field(default_factory=list)
    deadline: int | None = None


class Ledger:
    def __init__(self, app: App, invoke: pb.Invoke, read_at: int = 0):
        self.read_at = read_at
        self.answers: dict[str, tuple[pb.Declaration, str | None]] = {}
        self.app, self.invoke = app, invoke
        self.allowed = {invoke.fn}
        self.reads: dict[str, tuple[pb.Fetch, pb.Values]] = {}
        self.cached: dict[str, tuple[str, str]] = {}
        self.misses: set[tuple[str, str, str]] = set()

    def function(self, name: str) -> Function:
        if name not in self.allowed:
            raise ProtocolError("unreachable callable")
        return self.app.functions[name]

    def bind(self, fn: Function, declaration: pb.Declaration) -> tuple[str, str, str]:
        action = self.app.actions.get(declaration.action)
        if not fn.driver or not action or action not in fn.actions:
            raise ProtocolError("unauthorized action")
        resource, key = action.bind(self.invoke.owner, declaration.payload)
        return resource, action.kind, key

    def answer(self, declaration: pb.Declaration, row: tuple | None) -> pb.Answer:
        answer = pb.Answer(handle=uuid4().hex)
        if row:
            if row[2] is not None:
                answer.refusal = row[2]
            else:
                answer.result = row[1]
        self.answers[answer.handle] = (declaration, row[0] if row else None)
        return answer

    def resolve(self, token: str, declared: dict[tuple[str, str], int], *, pending: bool) -> tuple[int, str | None]:
        if token not in self.answers:
            raise ProtocolError("unknown receipt")
        d, operation = self.answers[token]
        key = (d.action, d.payload)
        if key not in declared or pending != (operation is None):
            raise ProtocolError("unbound or mismatched outcome")
        return declared[key], operation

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
            declared: dict[tuple[str, str], int] = {}
            resources = set()
            blocked = False
            for pos, slot in enumerate(trace.slots):
                if blocked:
                    raise ProtocolError("continued after blocked dependency")
                match slot.WhichOneof("use"):
                    case "declare":
                        d = slot.declare
                        resource, kind, key = self.bind(fn, d)
                        if resource in resources:
                            raise ProtocolError("duplicate resource")
                        resources.add(resource)
                        declared[d.action, d.payload] = len(proof.declarations)
                        proof.declarations.append(Declaration(pos, resource, kind, d.action, key, d.payload))
                    case "receipt":
                        _, operation = self.resolve(slot.receipt, declared, pending=False)
                        assert operation is not None
                        proof.receipts.append((pos, operation))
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
            if trace.HasField("deadline_ms"):
                if blocked or not fn.driver or trace.deadline_ms <= self.read_at:
                    raise ProtocolError("invalid timer")
                proof.deadline = trace.deadline_ms
                blocked = True
            if trace.waits:
                if blocked:
                    raise ProtocolError("multiple suspensions")
                for token in trace.waits:
                    i, _ = self.resolve(token, declared, pending=True)
                    declaration = proof.declarations[i]
                    if declaration.awaited:
                        raise ProtocolError("duplicate wait")
                    proof.declarations[i] = declaration._replace(awaited=True)
                blocked = True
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
