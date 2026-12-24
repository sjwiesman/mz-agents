"""Relay ordered sites under the live call grants of a single assignment."""

import asyncio
from dataclasses import astuple, dataclass, field
from uuid import uuid4

from pydantic import TypeAdapter
from websockets.asyncio.server import ServerConnection

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError, decode, reply
from mz_workflows.runtime.evidence import Policies, Policy, canonical_result, final_values
from mz_workflows.runtime.spans import check_question
from mz_workflows.saga import Acquisition
from mz_workflows.sdk.app import App, Function, encode
from mz_workflows.sdk.spans import SPAN, Boundary, Span, scope

from .codec import Change, Term, Update
from .inputs import (
    COMMIT,
    OBSERVE,
    BoundaryInput,
    Completion,
    DeclarationInput,
    Evaluation,
    Intent,
    NodeInput,
    Question,
    ReadInput,
    Reference,
    RowAnswer,
    RuleInput,
    Stage,
    StepAnswer,
    UseSite,
    WaitGroup,
    boundary_input,
)
from .providers import Answer
from .server import Server, point
from .waits import resolve

ROW = TypeAdapter(RowAnswer)
STEP = TypeAdapter(StepAnswer)
BOUNDARY = TypeAdapter(BoundaryInput)


def payload_size(value: Term) -> int:
    if isinstance(value, tuple):
        return sum(map(payload_size, value))
    return len(value.encode()) if isinstance(value, str) else 8


@dataclass
class Grant:
    handle: str
    fn: Function
    raw: str
    span: Span | None = None
    position: int = 0
    declarations: dict[int, Intent] = field(default_factory=dict)
    acquired: dict[int, Acquisition] = field(default_factory=dict)
    waiting: bool = False
    step: bool = False

    def site(self):
        self.position += 1
        return self.position - 1


class Stream:
    """Only the current call can request data. A return retires its grant."""

    def __init__(self, db: Server, app: App, job: Evaluation, events: asyncio.Queue):
        self.db, self.job, self.events = db, job, events
        self.policy = Policy(app, ":".join(job.owner))
        span = Span.decode(job.args) if job.fn == SPAN else None
        fn = app.functions[span.base if span else job.fn]
        self.stack = [Grant("", fn, job.args, span)]
        self.sequence = self.count = self.size = self.buffered = 0
        self.rows: list[Change] = []

    async def emit(self, channel: str, value: Term):
        self.count += 1
        if self.count > MAX_FACTS:
            raise ProtocolError("too many staged facts")
        size = payload_size(value)
        self.size += size
        if size > 8 << 20 or self.size > 64 << 20:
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
            if frame.span and frame.span.width > 1 and kind not in ("lookup", "end"):
                raise ProtocolError("structural span cannot execute")
            if frame.fn.final and kind not in ("fetch", "reread", "end"):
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
                    await self.emit("link", (frame.site(), ref.occurrence, ref.position))
                case "reread":
                    if not 0 < fact.reread <= frame.position:
                        raise ProtocolError("forward read")
                    await self.emit("reread", (frame.site(), fact.reread - 1))
                case "declare":
                    action = self.policy.app.actions.get(fact.declare.action)
                    if action and action.inverse_of:
                        raise ProtocolError("expected a compensation reference")
                    await self.declare(frame, fact.declare)
                case "compensate":
                    identifier = fact.compensate
                    acquired = frame.acquired.get(identifier)
                    if not acquired:
                        raise ProtocolError("unearned compensation")
                    forward = frame.declarations[identifier]
                    inverse = pb.Declaration(
                        action=forward.request.name + "$compensate", kind="commit", payload=acquired.model_dump_json()
                    )
                    await self.emit("reverse", (frame.position, forward.position))
                    await self.declare(frame, inverse)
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
        span = None
        if request.fn == SPAN and not request.step:
            span = Span.decode(raw)
            fn = parent.fn
            check_question(fn, span)
            if not parent.span or parent.span.width == 1:
                path, depth = scope(SPAN if parent.span else fn.name, parent.raw, fn.driver is not None)
                if (span.path, span.depth) != (path, depth):
                    raise ProtocolError("wrong loop scope")
        else:
            fn = self.policy.app.functions.get(request.fn)
            if not fn or fn not in parent.fn.calls or (parent.span and parent.span.width > 1):
                raise ProtocolError("unauthorized child")
            if request.step and (fn.maintained or fn.committed):
                raise ProtocolError("cannot freeze a call that acts")
            if encode(fn.args, fn.arguments(raw)) != raw:
                raise ProtocolError("noncanonical arguments")
        question = Question(request.fn, raw)
        key = (self.job.owner, question)
        index = "steps" if request.step else "range_reuse" if span else "reuse"
        hit = await point(self.db, index, self.job.id.epoch, key)
        if request.step:
            if hit is not None:
                step = STEP.validate_python(hit, strict=True)
                if step.sealed:
                    parent.site()
                    return pb.Found(result=step.value, sealed=True)
                hit = step.value
            parent.step = True
        child = str(self.sequence)
        pos = parent.site()
        await self.emit("link", (pos, child, pos))
        found = pb.Found(reference=pb.Reference(position=pos, occurrence=child))
        if hit is not None:
            if span:
                boundary = BOUNDARY.validate_python(hit, strict=True)
                if boundary.stopped not in (0, 1):
                    raise ProtocolError("invalid cached boundary")
                found.result = Boundary(bool(boundary.stopped), boundary.end, boundary.state).encode()
                await self.emit("cached_span", (child, astuple(span), boundary))
                ref = Reference(question, "", boundary)
            else:
                assert isinstance(hit, str)
                found.result = hit
                ref = Reference(question, hit, boundary_input(None))
            await self.emit("hit", (child, ref))
        else:
            if len(self.stack) >= 512:
                raise ProtocolError("call depth exceeded")
            self.stack.append(Grant(child, fn, raw, span))
        return found

    async def fetch(self, frame: Grant, request: pb.Fetch) -> pb.Values:
        if request.fn != frame.fn.name:
            raise ProtocolError("wrong grant")
        if request.effects or request.observations:
            if request.source or request.key or frame.fn.final:
                raise ProtocolError("mixed fetch")
            return await self.group(frame, request)
        if request.source not in frame.fn.inputs():
            raise ProtocolError("unauthorized source")
        epoch = self.job.id.epoch
        hit = await point(self.db, "rows", epoch, (request.source, request.key))
        if hit is None:
            default = await point(self.db, "blocked", epoch, request.source)
            row = RowAnswer(0 if default is None else 1, "")
        else:
            row = ROW.validate_python(hit, strict=True)
        pos = frame.site()
        await self.emit("read", ReadInput(pos, request.source, request.key, row.value, row.blocked))
        return pb.Values(read_id=pos + 1, payload=row.value or None, blocked=bool(row.blocked))

    async def rules(self, intent: Intent, policies: Policies):
        for kind, policy in policies:
            await self.emit("rule", RuleInput.of(intent.resource, kind, intent.request.target, policy))

    async def declare(self, frame: Grant, declaration: pb.Declaration):
        binding = self.policy.bind(frame.fn, declaration, frame.site())
        intent = frame.declarations[self.sequence] = binding.intent
        await self.emit("intent", intent)
        await self.rules(intent, binding.policies)
        for stock in binding.stock:
            await self.emit("stock", stock)

    async def group(self, frame: Grant, request: pb.Fetch) -> pb.Values:
        if len(set(request.effects)) != len(request.effects) or len(request.effects) + len(request.observations) > 4096:
            raise ProtocolError("invalid wait group")
        effects = []
        for identifier in request.effects:
            if identifier not in frame.declarations:
                raise ProtocolError("unknown declaration")
            effects.append(frame.declarations[identifier])
        queries = [self.policy.question(frame.fn, q) for q in request.observations]

        members = [(d.resource, d.request.target, d.request.kind) for d in effects]
        members.extend((q.fingerprint, q.args, OBSERVE) for q in queries)
        result = await resolve(self.db, self.job.id, self.job.owner, members)
        group = WaitGroup(frame.position, len(members))
        frame.waiting = result.waiting
        values = pb.Values()
        for i, (identifier, d) in enumerate(zip(request.effects, effects, strict=True)):
            answer = values.answers.add()
            if i not in result.members:
                await self.emit("hidden", (group, frame.site()))
                continue
            record = result.members[i]
            owned = record is not None and record.acquired_by == self.job.owner
            if record:
                self.answer(answer, record)
                if owned:
                    answer.acquired = True
                    frame.acquired[identifier] = Acquisition(
                        operation=record.operation, target=d.request.target, receipt=record.value
                    )
            site = UseSite(
                frame.site(),
                d.position,
                record.operation if record else "",
                0 if not record else 1 if owned else (3, 2, 4)[record.success],
                record.value if record and owned else "",
            )
            await self.emit("use", (group, site))
        for i, q in enumerate(queries, start=len(effects)):
            answer = values.observations.add()
            if i not in result.members:
                await self.emit("hidden", (group, frame.site()))
                continue
            record = result.members[i]
            if record:
                self.answer(answer, record)
            req = DeclarationInput(OBSERVE, q.name, "", q.args, -1)
            intent = Intent(
                frame.site(),
                q.fingerprint,
                req,
                int(not record),
                record.value if record else "",
                0 if not record else 1 if record.success else 2,
            )
            await self.emit("observation", (group, intent))
            await self.rules(intent, q.policies)
        return values

    @staticmethod
    def answer(answer: pb.Answer, record: Answer):
        match record.success:
            case 1:
                answer.result = record.value
            case 2:
                answer.unknown = record.value
            case _:
                answer.refusal = record.value

    async def close(self, frame: Grant, end: pb.End):
        kind = end.WhichOneof("outcome")
        span, fn = frame.span, frame.fn
        if kind == "deadline_ms" and (fn.final or end.deadline_ms <= self.job.id.epoch):
            raise ProtocolError("invalid timer")
        if (
            (kind == "step" and not (frame.step and end.step))
            or (kind == "suspended" and not end.suspended)
            or (kind == "paused" and not end.paused)
        ):
            raise ProtocolError("invalid suspension")
        boundary = None
        result = ""
        if span:
            if kind == "gap":
                if frame.position or not end.gap or (not frame.handle and span.width == 1):
                    raise ProtocolError("invalid gap")
            elif span.width > 1:
                if kind != "composed":
                    raise ProtocolError("expected structural return")
                result = "1" if end.composed else ""
            elif kind == "transition":
                tr = end.transition
                schema = fn.loops[span.transition].state
                if tr.end != span.lo + 1 or encode(schema, schema.validate_json(tr.state, strict=True)) != tr.state:
                    raise ProtocolError("invalid transition")
                boundary = Boundary(tr.stopped, tr.end, tr.state)
                result = tr.state
            elif kind not in ("step", "suspended", "paused", "deadline_ms"):
                raise ProtocolError("invalid leaf return")
            await self.emit("span", (astuple(span), boundary_input(boundary)))
        elif kind == "gap":
            # The assigned question always runs, so every run makes progress.
            if not frame.handle or frame.position or not end.gap:
                raise ProtocolError("invalid gap")
        elif kind == "final" and fn.final:
            result = end.final.result
            await self.final(frame, end.final)
        elif kind == "result" and not fn.final:
            canonical_result(fn, end.result)
            result = end.result
        elif kind not in ("step", "suspended", "paused", "deadline_ms"):
            raise ProtocolError("invalid terminal fact")
        if frame.step and kind not in ("step", "suspended"):
            raise ProtocolError("missing step suspension")
        q = Question(SPAN if span else fn.name, "" if fn.driver and not span else frame.raw)
        node = NodeInput(result, end.deadline_ms, int(end.gap))
        await self.emit("end", (q, node, frame.position, 2 if end.paused else int(end.step)))

    async def final(self, frame: Grant, final: pb.Final):
        values = final_values(frame.fn, final, frame.raw)
        pending = final.pending
        site = (pending.source, pending.accept, final.otherwise, final.deadline_ms, pending.timeout_ms)
        await self.emit("proposal", (uuid4().hex, len(values), *site))
        for i, value in enumerate(values, 1):
            await self.emit("item", (i, value))
        if policy := self.policy.app.decision_policy(frame.fn, frame.raw, pending.accept, pending.release):
            await self.emit("rule", RuleInput.of("", COMMIT, "", policy))
        for branch in pending.release.items():
            await self.emit("branch", branch)


async def invoke(db: Server, socket: ServerConnection, app: App, events: asyncio.Queue, job: Evaluation) -> Completion:
    pin = pb.Frame(
        assignment=pb.AssignmentId(slot=job.id.slot, epoch=job.id.epoch),
        invoke=pb.Invoke(owner=":".join(job.owner), fn=job.fn, args=job.args),
    )
    stream = Stream(db, app, job, events)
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
