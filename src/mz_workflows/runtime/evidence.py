"""Verify evidence against invocation-local capabilities before appending a batch."""

import json
from dataclasses import dataclass, field
from typing import NamedTuple
from uuid import uuid4

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.spans import Ranges, check_edges, check_question
from mz_workflows.saga import Acquisition, verify_saga
from mz_workflows.sdk.app import App, Demand, FinalPage, Function, encode
from mz_workflows.sdk.policy import Quotes, quotes
from mz_workflows.sdk.spans import SPAN, Span


def node_key(owner: str, fn: str, args: str) -> str:
    # Scope the exact JSON arguments to an immutable deployment and one owner.
    return f"{len(owner)}:{owner}{fn}:{args}"


class ReadRequest(NamedTuple):
    fn: str
    source: str
    key: str


class LookupRequest(NamedTuple):
    caller: str
    fn: str
    args: str
    step: bool
    span: Span | None = None


class Declaration(NamedTuple):
    pos: int
    resource: str
    kind: str
    action: str
    key: str
    payload: str
    quotes: Quotes
    awaited: bool = False
    promote_ms: int | None = None
    allocation: tuple[Demand, ...] | None = None
    provider_resource: str = ""


class Observation(NamedTuple):
    pos: int
    fingerprint: str
    name: str
    args: str
    expected: tuple[bool, str] | None
    quotes: Quotes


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
    acquisitions: dict[int, Acquisition] = field(default_factory=dict)
    receipt_declarations: dict[int, int] = field(default_factory=dict)
    deadline: int | None = None
    observations: list[Observation] = field(default_factory=list)
    proposal: str | None = None
    gap: bool = False

    def suspend_at(self, pos: int) -> None:
        """A blocked child ends this execution. Only its preceding evidence survives."""
        self.result = self.deadline = self.proposal = None
        self.children = {i: c for i, c in self.children.items() if i <= pos}
        self.reads = [r for r in self.reads if r[0] < pos]
        self.receipts = [r for r in self.receipts if r[0] < pos]
        self.observations = [q for q in self.observations if q.pos < pos]
        self.declarations = [d._replace(awaited=False) for d in self.declarations if d.pos < pos]


@dataclass
class FinalProof(Proof):
    values: list[str] = field(default_factory=list)
    terms: tuple[Demand, ...] = ()
    otherwise: str | None = None
    pending: pb.Until | None = None


def canonical_result(fn: Function, raw: str):
    value = fn.result.validate_json(raw, strict=True)
    if encode(fn.result, value) != raw:
        raise ProtocolError("noncanonical result")
    return value


def final_proof(fn: Function, trace: pb.Trace, driver_args: str) -> FinalProof:
    """All possible terminal alternatives must use the declared result schema."""
    fallback = trace.otherwise if trace.HasField("otherwise") else None
    if (fallback is not None) != (fn.allocation is not None):
        raise ProtocolError("missing or unauthorized allocation fallback")
    pending = trace.pending if trace.HasField("pending") else None
    alternatives = [] if fallback is None else [fallback]
    if pending is not None:
        if not fn.allows_pending(pending.source, pending.accept, pending.release):
            raise ProtocolError("invalid pending contract")
        alternatives.extend(pending.release.values())
    for raw in alternatives:
        canonical_result(fn, raw)
    typed = canonical_result(fn, trace.result)
    values = [trace.result]
    if isinstance(page := fn.final, FinalPage):
        # DDIR only assigns complete pages with distinct keys. A custom
        # SDK decoder must preserve the order of those pinned identities.
        assert fn.element
        keys = [item[page.key] for item in json.loads(driver_args)[page.items]]
        (driver,) = fn.arguments(driver_args)
        if keys != [getattr(item, page.key) for item in getattr(driver, page.items)]:
            raise ProtocolError("driver changed final identities")
        if len(typed) != len(keys):
            raise ProtocolError("expected one final value per input")
        values = [encode(fn.element, result) for result in typed]
    return FinalProof(trace.fn, trace.args, trace.result, values=values, otherwise=fallback, pending=pending)


class Ledger:
    def __init__(self, app: App, invoke: pb.Invoke, read_at: int = 0):
        self.read_at = read_at
        self.answers: dict[str, tuple[pb.Declaration, str | None, pb.Answer]] = {}
        self.app, self.invoke = app, invoke
        self.allowed = {Span.decode(invoke.args).base if invoke.fn == SPAN else invoke.fn}
        self.ranges: Ranges = {}
        self.cold: set[str] = set()
        self.questions: dict[str, tuple[str, Observation]] = {}
        self.steps: dict[str, tuple[str, bool]] = {}
        self.child_keys: dict[str, str] = {}
        self.reads: dict[str, tuple[ReadRequest, pb.Values]] = {}
        self.bindings: dict[tuple[Function, bytes], Declaration] = {}
        self.spans: dict[str, Span] = {}
        self.cached: dict[str, tuple[str, str]] = {}
        self.misses: set[tuple[str, str, str]] = set()

    def function(self, name: str) -> Function:
        if name not in self.allowed:
            raise ProtocolError("unreachable callable")
        return self.app.functions[name]

    def bind(self, fn: Function, declaration: pb.Declaration, pos: int = 0) -> Declaration:
        # Keep the binding private to this owner and pin. The exact bytes
        # include lifecycle, payload and the optional promotion delay.
        identity = fn, declaration.SerializeToString(deterministic=True)
        if identity in self.bindings:
            return self.bindings[identity]._replace(pos=pos)
        action = self.app.actions.get(declaration.action)
        if not fn.driver or not action:
            raise ProtocolError("unauthorized action")
        kind = declaration.kind
        if not fn.allows(action, kind):
            raise ProtocolError("unauthorized lifecycle")
        if declaration.HasField("promote_after_ms") and (
            kind != "maintain" or not fn.allows(action, "commit") or declaration.promote_after_ms <= 0
        ):
            raise ProtocolError("unauthorized promotion")
        delay = declaration.promote_after_ms if declaration.HasField("promote_after_ms") else None
        resource, key, costs = action.bind(self.invoke.owner, declaration.payload)
        self.bindings[identity] = Declaration(
            pos,
            resource,
            kind,
            action.name,
            key,
            declaration.payload,
            costs,
            promote_ms=delay,
            allocation=self.app.requirements(action, declaration.payload),
            provider_resource=digest("resource", [action.applied_by.name, key]) if action.applied_by else "",
        )
        return self.bindings[identity]

    def answer(self, declaration: pb.Declaration, row: tuple | None) -> pb.Answer:
        answer = pb.Answer(handle=uuid4().hex)
        if row:
            if row[2] is not None:
                answer.refusal = row[2]
            else:
                answer.result = row[1]
                root = self.app.functions.get(self.invoke.fn)
                if row[3] == self.invoke.owner and root and root.compensating:
                    answer.acquired_operation = row[0]
        self.answers[answer.handle] = (declaration, row[0] if row else None, answer)
        return answer

    def resolve(self, token: str, declared: dict[bytes, int], *, pending: bool) -> tuple[int, str | None]:
        if token not in self.answers:
            raise ProtocolError("unknown receipt")
        d, operation, _ = self.answers[token]
        key = d.SerializeToString(deterministic=True)
        if key not in declared or pending != (operation is None):
            raise ProtocolError("unbound or mismatched outcome")
        return declared[key], operation

    def question(self, caller: str, query: pb.Query) -> Observation:
        obs = self.app.observables.get(query.name)
        if not obs or obs not in self.function(caller).observes:
            raise ProtocolError("unauthorized observation")
        args = obs.args.validate_json(query.args, strict=True)
        if encode(obs.args, args) != query.args:
            raise ProtocolError("noncanonical observation")
        key = digest("observe", [self.app.build, self.invoke.owner, obs.name, obs.version, query.args])
        return Observation(0, key, obs.name, query.args, None, quotes(self.invoke.owner, *args, calls=obs.calls))

    def observed(self, caller: str, q: Observation, row: tuple[bool, str] | None) -> pb.Answer:
        answer = pb.Answer(handle=uuid4().hex)
        if row:
            success, value = row
            if success:
                answer.result = value
            else:
                answer.refusal = value
            q = q._replace(expected=row)
        self.questions[answer.handle] = (caller, q)
        return answer

    def use_observation(self, fn: Function, proof: Proof, token: str, pos: int, pending: bool):
        if token not in self.questions:
            raise ProtocolError("unknown observation")
        caller, q = self.questions[token]
        if caller != fn.name or pending != (q.expected is None):
            raise ProtocolError("mismatched observation")
        proof.observations.append(q._replace(pos=pos))

    def check_fetch(self, fetch: pb.Fetch) -> ReadRequest:
        if fetch.source not in self.function(fetch.fn).inputs():
            raise ProtocolError("unauthorized source")
        return ReadRequest(fetch.fn, fetch.source, fetch.key)

    def supply(self, fetch: ReadRequest, payload: str | None, blocked: bool) -> pb.Values:
        values = pb.Values(handle=uuid4().hex, blocked=blocked)
        if payload is not None and not blocked:
            values.payload = payload
        self.reads[values.handle] = (fetch, values)
        return values

    def span(self, raw: str) -> Span:
        if raw not in self.spans:
            span = Span.decode(raw)
            check_question(self.function(span.base), span)
            self.spans[raw] = span
        return self.spans[raw]

    def check_lookup(self, lookup: pb.Lookup) -> LookupRequest:
        caller = self.function(lookup.caller)
        if lookup.fn == SPAN and not lookup.step:
            span = self.span(lookup.args)
            if span.base != caller.name:
                raise ProtocolError("unauthorized transition")
            return LookupRequest(caller.name, SPAN, lookup.args, False, span)
        fn = self.app.functions.get(lookup.fn)
        if lookup.step and not caller.driver:
            raise ProtocolError("seals require workflow authority")
        if fn is None or fn not in caller.calls:
            raise ProtocolError("unauthorized child")
        args = fn.arguments(lookup.args)
        if encode(fn.args, args) != lookup.args:
            raise ProtocolError("noncanonical arguments")
        return LookupRequest(caller.name, fn.name, lookup.args, lookup.step)

    def found(self, lookup: LookupRequest, hit: tuple | None, *, cold: bool = False) -> pb.Found:
        key = node_key(self.invoke.owner, lookup.fn, lookup.args)
        if lookup.step:
            handle = uuid4().hex
            self.steps[handle] = (key, hit is not None)
            return pb.Found(handle=handle, result=hit[0] if hit else None)
        if hit is None:
            if not lookup.span:
                self.allowed.add(lookup.fn)
            elif cold:
                self.cold.add(lookup.span.seed)
            self.misses.add((lookup.caller, lookup.fn, lookup.args))
            return pb.Found(cold=cold and lookup.span is not None)
        eid, result = hit
        if lookup.span:
            # DDIR can only return a previously verified boundary at this pin.
            self.ranges[eid] = (lookup.span, result)
            result = result.encode()
        handle = uuid4().hex
        self.cached[handle] = (lookup.caller, eid)
        self.child_keys[eid] = key
        return pb.Found(handle=handle, result=result)

    def verify(self, result: pb.RoundResult) -> list[Proof]:
        if not result.nodes:
            raise ProtocolError("missing result")
        proofs: list[Proof] = []
        referenced: set[int] = set()
        for trace in result.nodes:
            span = self.span(trace.args) if trace.fn == SPAN else None
            fn = self.function(span.base if span else trace.fn)
            value = trace.result if trace.HasField("result") else None
            if trace.finalized != (bool(fn.final) and value is not None):
                raise ProtocolError("incorrect final return marker")
            if fn.final and (
                len(result.nodes) != 1
                or trace.fn != fn.name
                or trace.HasField("deadline_ms")
                or trace.gap
                or trace.proposal
                or trace.missing
                or trace.waits
                or any(slot.WhichOneof("use") != "read" for slot in trace.slots)
                or {slot.read for slot in trace.slots} != self.reads.keys()
            ):
                raise ProtocolError("expected a pure final root covering every fetch")
            if not trace.finalized and (trace.HasField("otherwise") or trace.HasField("pending")):
                raise ProtocolError("final alternatives require a completed decision")
            proof = final_proof(fn, trace, self.invoke.args) if trace.finalized else Proof(trace.fn, trace.args, value)
            declared: dict[bytes, int] = {}
            resources = set()
            blocked = False
            for pos, slot in enumerate(trace.slots):
                if blocked:
                    raise ProtocolError("continued after blocked dependency")
                match slot.WhichOneof("use"):
                    case "sealed":
                        if not fn.driver or slot.sealed not in self.steps or not self.steps[slot.sealed][1]:
                            raise ProtocolError("invalid seal")
                    case "observation":
                        self.use_observation(fn, proof, slot.observation, pos, False)
                    case "declare":
                        d = slot.declare
                        bound = self.bind(fn, d, pos)
                        if bound.resource in resources:
                            raise ProtocolError("duplicate resource")
                        resources.add(bound.resource)
                        declared[d.SerializeToString(deterministic=True)] = len(proof.declarations)
                        proof.declarations.append(bound)
                    case "receipt":
                        index, operation = self.resolve(slot.receipt, declared, pending=False)
                        assert operation is not None
                        proof.receipts.append((pos, operation))
                        proof.receipt_declarations[pos] = proof.declarations[index].pos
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
                        cold = child.fn == SPAN and self.ranges[child.eid][0].seed in self.cold
                        if not cold and (fn.name, child.fn, child.args) not in self.misses:
                            raise ProtocolError("unrequested child")
                        referenced.add(slot.local)
                        proof.children[pos] = child.eid
                        blocked = child.result is None
                    case _:
                        raise ProtocolError("empty slot")
            if fn.compensating:
                proof.acquisitions = verify_saga(self.app, trace, self.answers)
            boundary = check_edges(trace, fn, proof.children, self.ranges, span)
            if trace.gap:
                blocked = proof.gap = True
            if trace.HasField("deadline_ms"):
                if blocked or not fn.driver or trace.deadline_ms <= self.read_at:
                    raise ProtocolError("invalid timer")
                proof.deadline = trace.deadline_ms
                blocked = True
            if trace.proposal:
                child_id = proof.children.get(len(trace.slots) - 1)
                if (
                    blocked
                    or not fn.driver
                    or not child_id
                    or self.steps.get(trace.proposal) != (self.child_keys[child_id], False)
                ):
                    raise ProtocolError("invalid step proposal")
                proof.proposal = self.child_keys[child_id]
                blocked = True
            if trace.waits or trace.missing:
                if blocked:
                    raise ProtocolError("multiple suspensions")
                for pos, token in enumerate(trace.missing, len(trace.slots)):
                    self.use_observation(fn, proof, token, pos, True)
                for token in trace.waits:
                    i, _ = self.resolve(token, declared, pending=True)
                    declaration = proof.declarations[i]
                    if declaration.awaited:
                        raise ProtocolError("duplicate wait")
                    proof.declarations[i] = declaration._replace(awaited=True)
                blocked = True
            if blocked != (value is None):
                raise ProtocolError("invalid blocked result")
            if span:
                self.ranges[proof.eid] = (span, boundary)
            elif value is not None and not trace.finalized:
                canonical_result(fn, value)
            self.child_keys[proof.eid] = node_key(self.invoke.owner, proof.fn, proof.args)
            proofs.append(proof)
        root = proofs[-1]
        if (root.fn, root.args) != (self.invoke.fn, self.invoke.args) or len(referenced) != len(proofs) - 1:
            raise ProtocolError("unbound result")
        if root.gap and (root.fn != SPAN or self.span(root.args).width == 1):
            raise ProtocolError("empty invocation")
        driver = self.function(root.fn).driver if root.fn != SPAN else None
        if driver:
            root.reads.append((-1, driver.name, self.invoke.owner.split(":", 1)[1], root.args, False))
        if isinstance(root, FinalProof):
            root.terms = self.app.requirements(self.function(root.fn), root.args) or ()
        return proofs
