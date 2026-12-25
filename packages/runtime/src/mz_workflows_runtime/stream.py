"""Relay ordered sites under the live call grants of a single assignment."""

import asyncio
from dataclasses import dataclass, field
from uuid import uuid4

from websockets.asyncio.server import ServerConnection

from mz_workflows_contracts import dumps
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError, decode, reply

from .codec import NONE, Change, Tagged, Term, Update, checked
from .evidence import Policies, Policy, canonical, canonical_result, final_values
from .inputs import (
    Audience,
    Completion,
    DeclarationInput,
    DeclarationSite,
    EndSite,
    Evaluation,
    Handle,
    ObservationSite,
    Operation,
    Question,
    Read,
    ReceiptKey,
    Reference,
    RowAnswer,
    RuleInput,
    Stage,
    StepAnswer,
    UseResult,
    UseSite,
    WaitGroup,
)
from .invocation import answer, decision, ending, observed, read, used, values
from .registry import Deployed
from .rules import Compiled
from .server import Server, point
from .sizes import FIXED, IN_DOUBT, MAX_FACT, MAX_STAGED, policy_size, text_size
from .waits import resolve

# A flag and a value. RowAnswer and StepAnswer say what the flag means.
FLAGGED = (range(2), str)


@dataclass
class Grant:
    handle: Tagged  # a Handle
    fn: Function
    raw: str
    position: int = 0
    declarations: dict[int, DeclarationSite] = field(default_factory=dict)
    # The same declarations as the worker sent them. A compensation derives its rules from here.
    sent: dict[int, pb.Declaration] = field(default_factory=dict)
    # What this saga obtained itself, as the target of the inverse that gives it back.
    acquired: dict[int, str] = field(default_factory=dict)
    waiting: bool = False
    step: bool = False

    def site(self):
        self.position += 1
        return self.position - 1


class Stream:
    """Only the current call can request data. A return retires its grant."""

    def __init__(self, db: Server, deployed: Deployed, job: Evaluation, events: asyncio.Queue):
        self.db, self.deployed, self.job, self.events = db, deployed, job, events
        self.policy = Policy(deployed, ":".join(job.owner))
        # The rules of every request so far, by resource, operation and target.
        self.quoted: dict[tuple[str, Operation, str], Compiled | None] = {}
        self.stack = [Grant(Handle.ROOT_HANDLE(), deployed.functions[job.fn], job.args)]
        self.sequence = self.count = self.size = self.buffered = 0
        self.rows: list[Change] = []

    async def emit(self, channel: str, value: Term, *texts: str, extra: int = 0):
        """Stage a fact. The texts and any extra size count toward the limits, and the value does not."""
        self.count += 1
        if self.count > MAX_FACTS:
            raise ProtocolError("too many staged facts")
        size = FIXED[channel] + text_size(texts) + extra
        self.size += size
        if size > MAX_FACT or self.size > MAX_STAGED:
            raise ProtocolError("staged data limit exceeded")
        if self.buffered + size > 65536:
            await self.flush()
        self.buffered += size
        self.rows.append((channel, Update(self.job.id, (self.count, self.stack[-1].handle, value))))
        if len(self.rows) >= MAX_BATCH:
            await self.flush()

    async def flush(self):
        if self.rows:
            await self.events.put(Stage(self.rows))
            self.rows = []
            self.buffered = 0

    async def batch(self, batch: pb.Batch) -> pb.Values | pb.Found | None:
        if batch.first != self.sequence + 1 or not 1 <= len(batch.facts) <= MAX_BATCH:
            raise ProtocolError("invalid fact sequence")
        answer = None
        for fact in batch.facts:
            self.sequence += 1
            if not self.stack or answer is not None or self.sequence > MAX_FACTS:
                raise ProtocolError("unexpected fact")
            frame = self.stack[-1]
            kind = fact.WhichOneof("site")
            if (frame.step or frame.waiting) and kind != "end":
                raise ProtocolError("continued after suspension")
            if frame.fn.HasField("decision") and kind not in ("fetch", "reread", "end"):
                raise ProtocolError("expected pure final workflow")
            match kind:
                case "lookup":
                    answer = await self.lookup(frame, fact.lookup)
                case "fetch":
                    answer = await self.fetch(frame, fact.fetch)
                case "repeat":
                    ref = fact.repeat
                    if ref.position >= frame.position:
                        raise ProtocolError("forward call")
                    await self.emit("link", (frame.site(), ref.occurrence, ref.position), ref.occurrence)
                case "reread":
                    if not 0 < fact.reread <= frame.position:
                        raise ProtocolError("forward read")
                    await self.emit("reread", (frame.site(), fact.reread - 1))
                case "declare":
                    await self.declare(frame, fact.declare)
                case "compensate":
                    identifier = fact.compensate
                    acquired = frame.acquired.get(identifier)
                    if not acquired:
                        raise ProtocolError("unearned compensation")
                    forward = frame.declarations[identifier]
                    name = self.deployed.inverses.get(forward.request.name, "")
                    inverse = pb.Declaration(action=name, kind="commit", payload=acquired)
                    await self.emit("reverse", (frame.position, forward.position))
                    await self.declare(frame, inverse, frame.sent[identifier])
                case "end":
                    await self.close(frame, fact.end)
                    self.stack.pop()
                case _:
                    raise ProtocolError("empty fact")
        return answer

    async def finish(self, message: pb.Finish) -> Completion:
        if self.stack or message.count != self.sequence:
            raise ProtocolError("incomplete fact stream")
        await self.flush()
        return Completion(self.job.id, self.count)

    async def lookup(self, parent: Grant, request: pb.Lookup) -> pb.Found:
        if request.caller != parent.fn.name:
            raise ProtocolError("unauthorized call")
        raw = request.args
        if request.fn not in parent.fn.calls:
            raise ProtocolError("unauthorized child")
        fn = self.deployed.functions[request.fn]
        if request.step and (fn.maintain or fn.commit):
            raise ProtocolError("cannot freeze a call that acts")
        canonical(fn.compute.args, raw, "arguments")
        question = Question.HELPER((request.fn, raw))
        key = (self.job.owner, question)
        index = "steps" if request.step else "reuse"
        hit = await point(self.db, index, self.job.id.epoch, key)
        if request.step:
            if hit is not None:
                step = StepAnswer(*checked(FLAGGED, hit))
                if step.sealed:
                    parent.site()
                    return pb.Found(result=step.value, sealed=True)
                hit = step.value
            parent.step = True
        child = str(self.sequence)
        pos = parent.site()
        await self.emit("link", (pos, child, pos), child)
        found = pb.Found(reference=pb.Reference(position=pos, occurrence=child))
        if hit is not None:
            assert isinstance(hit, str)
            found.result = hit
            await self.emit("hit", (child, Reference(question, hit)), child, request.fn, raw, hit)
        else:
            if len(self.stack) >= 512:
                raise ProtocolError("call depth exceeded")
            self.stack.append(Grant(Handle.CHILD_HANDLE(child), fn, raw))
        return found

    async def fetch(self, frame: Grant, request: pb.Fetch) -> pb.Values:
        if request.fn != frame.fn.name:
            raise ProtocolError("wrong grant")
        if request.effects or request.observations:
            if request.source or request.key or frame.fn.HasField("decision"):
                raise ProtocolError("mixed fetch")
            return await self.group(frame, request)
        if request.source not in (*frame.fn.views, *("@" + name for name in frame.fn.outputs)):
            raise ProtocolError("unauthorized source")
        epoch = self.job.id.epoch
        hit = await point(self.db, "rows", epoch, (request.source, request.key))
        if hit is None:
            result = read(None, blocked=await point(self.db, "blocked", epoch, request.source) is not None)
        else:
            row = RowAnswer(*checked(FLAGGED, hit))
            result = read(row, blocked=bool(row.blocked))
        pos = frame.site()
        reply = values(pos, result)
        await self.emit(
            "read", Read(pos, request.source, request.key, result), request.source, request.key, reply.payload
        )
        return reply

    async def rules(self, intent: DeclarationSite | ObservationSite, policies: Policies):
        """Equal rules for one request collapse in the engine. Different ones would be added together."""
        for kind, policy in policies:
            if self.quoted.setdefault((intent.resource, kind, intent.request.target), policy) != policy:
                raise ProtocolError("conflicting rules for one request")
            if policy:
                await self.rule(intent.resource, kind, intent.request.target, policy)

    async def rule(self, resource: str, kind: Operation, target: str, policy: Compiled):
        row = RuleInput.of(resource, kind, target, policy)
        await self.emit("rule", row, resource, target, extra=policy_size(policy))

    async def declare(self, frame: Grant, declaration: pb.Declaration, forward: pb.Declaration | None = None):
        binding = self.policy.bind(frame.fn, declaration, frame.site(), forward)
        intent = frame.declarations[self.sequence] = binding.intent
        frame.sent[self.sequence] = declaration
        request = intent.request
        await self.emit("intent", intent, intent.resource, request.name, request.key, request.target)
        await self.rules(intent, binding.policies)
        for stock in binding.stock:
            await self.emit("stock", stock, stock.resource, stock.target, stock.pool, stock.key, stock.provider)

    async def group(self, frame: Grant, request: pb.Fetch) -> pb.Values:
        if len(set(request.effects)) != len(request.effects) or len(request.effects) + len(request.observations) > 4096:
            raise ProtocolError("invalid wait group")
        effects = []
        for identifier in request.effects:
            if identifier not in frame.declarations:
                raise ProtocolError("unknown declaration")
            effects.append(frame.declarations[identifier])
        queries = [self.policy.question(frame.fn, q) for q in request.observations]

        me = Audience.PRIVATE(self.job.owner)
        members = [ReceiptKey(d.resource, d.request.target, d.request.kind, me) for d in effects]
        members.extend(ReceiptKey(q.fingerprint, q.args, Operation.OBSERVE(), me) for q in queries)
        result = await resolve(self.db, self.job.id, members)
        group = WaitGroup(frame.position, len(members))
        frame.waiting = result.waiting
        reply = pb.Values()
        for i, (identifier, d) in enumerate(zip(request.effects, effects, strict=True)):
            member = reply.answers.add()
            if i not in result.members:
                await self.emit("hidden", (group, frame.site()))
                continue
            record = result.members[i]
            found = used(record, self.job.owner)
            acquired = UseResult.of(found) is UseResult.ACQUIRED
            receipt = record.outcome.payload if record and acquired else ""
            answer(member, record, acquired=acquired)
            if record and acquired:
                frame.acquired[identifier] = dumps(
                    {"operation": record.operation, "target": d.request.target, "receipt": receipt}
                )
            texts = (record.operation, checked(str, receipt)) if record else ()
            doubted = IN_DOUBT if UseResult.of(found) is UseResult.IN_DOUBT else 0
            await self.emit("use", (group, UseSite(frame.site(), d.position, found)), *texts, extra=doubted)
        for i, q in enumerate(queries, start=len(effects)):
            member = reply.observations.add()
            if i not in result.members:
                await self.emit("hidden", (group, frame.site()))
                continue
            record = result.members[i]
            answered = observed(record)
            answer(member, record)
            req = DeclarationInput(Operation.OBSERVE(), q.name, "", q.args, NONE)
            site = ObservationSite(frame.site(), q.fingerprint, req, answered)
            texts = (q.fingerprint, q.name, q.args, checked(str, record.outcome.payload) if record else "")
            await self.emit("observation", (group, site), *texts)
            await self.rules(site, q.policies)
        return reply

    async def close(self, frame: Grant, end: pb.End):
        kind = end.WhichOneof("outcome")
        fn, final = frame.fn, frame.fn.HasField("decision")
        if kind == "deadline_ms" and (final or end.deadline_ms <= self.job.id.epoch):
            raise ProtocolError("invalid timer")
        if (
            (kind == "step" and not (frame.step and end.step))
            or (kind == "suspended" and not end.suspended)
            or (kind == "paused" and not end.paused)
        ):
            raise ProtocolError("invalid suspension")
        if kind == "gap":
            # The assigned question always runs, so every run makes progress.
            if Handle.of(frame.handle) is Handle.ROOT_HANDLE or frame.position or not end.gap:
                raise ProtocolError("invalid gap")
        elif kind == "final" and final:
            await self.final(frame, end.final)
        elif kind == "result" and not final:
            canonical_result(fn, end.result)
        elif kind not in ("step", "suspended", "paused", "deadline_ms"):
            raise ProtocolError("invalid terminal fact")
        if frame.step and kind not in ("step", "suspended"):
            raise ProtocolError("missing step suspension")
        # Only a compute has arguments of its own. The arguments of a workflow are its driver row.
        question = Question.HELPER((fn.name, frame.raw)) if fn.HasField("compute") else Question.ROOT(fn.name)
        # A final result counts here and as an item, although only the items carry it to the engine.
        texts = (fn.name, frame.raw if fn.HasField("compute") else "", end.final.result if final else end.result)
        await self.emit("end", EndSite(question, ending(end), frame.position), *texts)

    async def final(self, frame: Grant, final: pb.Final):
        results = final_values(self.deployed, frame.fn, final, frame.raw)
        policy = self.policy.decision(frame.fn, final)
        terms = decision(uuid4().hex, len(results), final)
        await self.emit("proposal", terms, final.pending.source, final.pending.accept, final.otherwise)
        for i, value in enumerate(results, 1):
            await self.emit("item", (i, value), value)
        if policy:
            await self.rule("", Operation.COMMIT, "", policy)
        for branch in final.pending.release.items():
            await self.emit("branch", branch, *branch)


async def invoke(
    db: Server, socket: ServerConnection, deployed: Deployed, events: asyncio.Queue, job: Evaluation
) -> Completion:
    pin = pb.Frame(
        assignment=pb.AssignmentId(slot=job.id.slot, epoch=job.id.epoch),
        invoke=pb.Invoke(owner=":".join(job.owner), fn=job.fn, args=job.args),
    )
    stream = Stream(db, deployed, job, events)
    await socket.send(pin.SerializeToString())
    while True:
        frame = decode(await socket.recv(), "batch", "finish", "failure", pin=pin)
        if frame.HasField("failure"):
            raise ProtocolError(f"worker failed: {frame.failure}")
        if frame.HasField("finish"):
            return await stream.finish(frame.finish)
        answer = await stream.batch(frame.batch)
        if isinstance(answer, pb.Values):
            await socket.send(reply(pin, values=answer))
        elif isinstance(answer, pb.Found):
            await socket.send(reply(pin, found=answer))
