"""Run a lesson: the real SDK and engine, with a log of row changes in place of Materialize.

The worker relay, the provider calls, the dispatch and the input encoding are the runtime's own. This
host replaces what a page lacks. It reads the engine synchronously, so workflow code needs no second
stack, and it closes one cut at a time instead of following a subscription.
"""

import asyncio
import json
import re
import sys
import traceback
from datetime import UTC, datetime, timedelta
from types import ModuleType, SimpleNamespace

from course import Questions, You
from mz_workflows import App
from mz_workflows.agents.agent import Steps
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.runtime import engine, providers
from mz_workflows.runtime.bridge import BINDING, WAITING
from mz_workflows.runtime.codec import Update, updates
from mz_workflows.runtime.deployment import registration, validate
from mz_workflows.runtime.inputs import Authorize, Evaluation, Slot, Stage, changes, source_change
from mz_workflows.runtime.server import Server, ServerError, Tail
from mz_workflows.runtime.stream import Stream
from mz_workflows.sdk.rules import MOST
from mz_workflows.sdk.spans import SPAN, Span
from mz_workflows.sdk.worker import Batch, Ctx, call_provider, inquire, perform

START = datetime(2027, 1, 4, 9, tzinfo=UTC)
MOST_CUTS = 400
WORKERS = 2


class LessonError(Exception):
    """A mistake in the reader's program or log."""

    def __init__(self, where: str, line: int | None, message: str):
        super().__init__(message)
        self.where, self.line, self.message = where, line, message


def drive(coroutine):
    """Finish a coroutine that never waits. Every engine read here is answered at once."""
    try:
        coroutine.send(None)
    except StopIteration as done:
        return done.value
    raise ServerError("a read suspended")


async def in_order(*reads):
    return [await read for read in reads]


# receipt() reads two scopes at once. The order does not matter to it.
providers.asyncio = SimpleNamespace(gather=in_order)


class PageServer(Server):
    """The runtime's client, with a function call in place of a subprocess."""

    def __init__(self, send):
        super().__init__(None, engine.INPUTS)
        self.send = send

    async def request(self, command: str, *, tail: Tail | None = None):
        tag = f"r{next(self.requests)}"
        if tail is not None:
            self.tails[tag] = tail
        self.rows[tag] = tail.pending if tail is not None else []
        data, at = self.send(f"{tag} {command}\n"), 0
        done = failed = None
        while at < len(data):
            end = data.index(b"\n", at)
            name, kind, *rest = data[at:end].decode().strip().split(" ", 2)
            at = end + 1
            message = rest[0] if rest else ""
            if kind == "frame":
                part, size = message.split()
                payload, at = data[at : at + int(size)], at + int(size)
                if part == "data":
                    self.rows[name].extend(updates(payload))
                elif part == "progress":
                    self.tails[name].upper = int.from_bytes(payload, "little")
            elif kind == "ok":
                done = name
            else:
                failed = message
        if failed or done != tag:
            raise ServerError(failed or "no reply")
        return self.rows[tag] if tag in self.tails else self.rows.pop(tag)


class Engine:
    """An engine with the program loaded. Loading is the slow part, so the page keeps one ready."""

    def __init__(self, send):
        self.db = PageServer(send)
        drive(self.db.request(f"load mw begin\n{engine.program(WORKERS)}\nmw end-load"))
        self.tails = {name: drive(self.db.tail(name)) for name in engine.TAILS}


class Host:
    def __init__(self, app: App, loaded: Engine, *, unit: timedelta):
        validate(app)
        self.app, self.unit = app, unit
        self.db, self.tails = loaded.db, loaded.tails
        self.slots = {n: Slot(n) for n in range(1, WORKERS + 1)}
        self.replies: list = list(self.slots.values())
        self.changes = list(registration(app))
        self.calls: dict[int, asyncio.Task] = {}
        self.lines = {n: Line(self) for n in self.slots}
        self.rows: dict[tuple[str, str], list] = {}
        self.heads: dict[tuple[str, str, str], object] = {}
        self.history: list[tuple] = []
        self.trace: list[dict] = []
        self.time = 0
        self.views = {name.rpartition(".")[2]: view for name, view in app.views.items()}

    # --- Time. The reader's times are small integers. The engine sees milliseconds.

    def at(self, time: int) -> datetime:
        return START + time * self.unit

    def epoch(self, time: int) -> int:
        return round(self.at(time).timestamp() * 1000)

    # --- What Materialize does with the application's rows. See runtime/inputs.sql.

    def events(self, view, key: str, payload: str):
        row = json.loads(payload)
        yield "rows", view.name, key, payload, None, None, None
        for name in view.fields:
            n = row.get(name)
            if type(n) is int and abs(n) <= MOST:
                yield "facts", view.name, key, "", name, n, None
        if isinstance(row.get("outcome"), str):
            yield "labels", view.name, key, payload, row["outcome"], None, None
        for fn, items, member, _ in self.app.finalizers():
            if items is not None and self.app.functions[fn].driver is view:
                members = row.get(items) or []
                for place, item in enumerate(members, 1):
                    yield "members", fn, key, str(item.get(member) or ""), None, place, len(members)

    def set_row(self, view, key: str, row: dict | None):
        """Replace the row with this key, or remove it."""
        old = self.rows.pop((view.name, key), [])
        new = []
        if row is not None:
            new = list(self.events(view, key, json.dumps(row, ensure_ascii=False, sort_keys=True)))
            self.rows[view.name, key] = new
        for diff, events in ((-1, old), (1, new)):
            other = new if diff < 0 else old
            self.changes.extend(source_change(diff, *event) for event in events if event not in other)

    def settle_by_hand(self, action: str, key: str, receipt, refusal: str | None):
        """What a person writes in mw.settlements about an unknown outcome."""
        for row in self.unknown():
            if (row["action"], row["action_key"]) == (action, key):
                happened = refusal is None
                text = json.dumps(receipt, ensure_ascii=False) if happened else refusal
                undo = int(row["target"] is None)
                change = source_change(1, "by_hand", action, row["operation"], text, None, int(happened), undo)
                if found := providers.finding(self.app, change):
                    self.changes.append(found)
                    return
                raise ValueError("this receipt is not what the action returns")
        raise ValueError(f"no outcome of {action} {key} is unknown now")

    # --- One cut: feed what changed, read what the engine decided, give the work to workers.

    def advance(self, epoch: int) -> bool:
        pending, self.changes = self.changes, []
        for ticket, event in enumerate(self.replies, 1):
            if not isinstance(event, (Slot, Authorize)):
                self.slots[event.id.slot].epoch = None
            pending.extend(changes(event, ticket, epoch))
        moved = bool(self.replies)
        self.replies = []
        drive(self.db.advance(pending, epoch))
        for stamp, delta in engine.output_batches(self.tails, epoch):
            for row in delta.get("send", ()):
                slot, _ = row.key
                self.lines[slot].owner = ":".join(providers.COMMAND.validate_python(row.value).owner)
            engine.dispatch(self.slots, stamp, delta)
            moved = moved or any(delta.values())
            for row in delta.pop("history", []):
                if row.diff > 0:
                    self.record(providers.history_row(row))
            self.publish(delta)
        return moved

    def record(self, row: tuple):
        """Keep the operation. An allocation has no provider, so its event comes from here."""
        self.history.append(row)
        _, owner, _, kind, action, key, target, _, result, refusal, status, *_ = row
        if kind != "observe" and self.app.actions[action].local:
            what = "refused" if status != "result" else "released" if target is None else "held"
            self.note(what, owner, action, None, key, answer=refusal if what == "refused" else result)

    def publish(self, delta: dict[str, list[Update]]):
        batch = {}
        for kind, rows in delta.items():
            for row in rows:
                key = (kind, *row.key)
                if row.diff > 0:
                    batch[key] = row.value
                elif kind != "releases":
                    batch.setdefault(key, None)
        for key, value in batch.items():
            if value is None:
                self.heads.pop(key, None)
            else:
                self.heads[key] = value

    async def put(self, event):
        """Stands in for the pump's queue."""
        if isinstance(event, Stage):
            drive(self.db.stage(event.rows))
        else:
            self.replies.append(event)

    async def work(self) -> bool:
        """Let each worker do what it was given, in slot order."""
        busy = False
        for slot in self.slots.values():
            while not slot.jobs.empty():
                busy = True
                job = slot.jobs.get_nowait()
                if isinstance(job, Evaluation):
                    self.replies.append(self.evaluate(job))
                else:
                    line = self.lines[slot.number]
                    self.calls[slot.number] = asyncio.create_task(providers.deliver(line, self.app, self, job, slot))
                    before = len(self.replies)
                    while len(self.replies) == before:
                        await asyncio.sleep(0)
            if slot.number in self.calls and not slot.delivery.empty():
                busy = True
                self.replies.append(await self.calls.pop(slot.number))
        return busy

    async def step(self, time: int):
        """Move to a time, then close cuts until nothing is left to do."""
        self.time = time
        epoch = max(self.epoch(time), self.db.epoch + 1)
        for _ in range(MOST_CUTS):
            moved = self.advance(epoch)
            if not (await self.work() or moved):
                return
            epoch += 1
        raise LessonError("program", None, "This program keeps changing its mind and never settles.")

    # --- A worker's side of an evaluation, without the second stack.

    def evaluate(self, job: Evaluation):
        stream = Stream(self.db, self.app, job, self)
        span = Span.decode(job.args) if job.fn == SPAN else None
        fn = self.app.functions[span.base if span else job.fn]
        owner = ":".join(job.owner)
        self.note("ran", owner, job.fn, fn, job.args, span)

        def exchange(batch: pb.Batch):
            answer = drive(stream.batch(batch))
            fact = batch.facts[-1]
            if fact.WhichOneof("site") == "lookup":
                assert isinstance(answer, pb.Found)
                known = answer.HasField("result")
                self.note("reused" if known else "ran", owner, fact.lookup.fn, None, fact.lookup.args)
                return pb.Frame(found=answer)
            return pb.Frame(values=answer) if isinstance(answer, pb.Values) else None

        batch = Batch(128, exchange)
        ctx = Ctx(fn, job.args, job.id.epoch, batch, span)
        body = ctx.range() if span else ctx.execute()
        try:
            body.send(None)
        except StopIteration:
            batch.flush()
        else:
            body.close()
            raise LessonError("program", None, "Workflow code can wait only for things it gets from ctx.")
        return drive(stream.finish(pb.Finish(count=batch.count)))

    def note(self, what: str, owner: str, name: str, fn=None, args: str = "", span: Span | None = None, **more):
        entry = {"time": self.time, "what": what, "owner": owner, "name": name, "args": args, **more}
        if name == SPAN:
            span = span or Span.decode(args)
            entry.update(name=span.transition, args=span.inputs, lo=span.lo, width=span.width)
        if fn is not None and fn.driver and not span:
            entry["args"] = ""
        self.trace.append(entry)

    # --- The views a reader would query.

    def unknown(self) -> list[dict]:
        rows = {}
        for op, owner, _, _, action, key, target, _, _, refusal, status, *_ in self.history:
            if status == "unknown":
                rows[op] = dict(operation=op, owner=owner, action=action, action_key=key, target=target, reason=refusal)
            else:
                rows.pop(op, None)
        return list(rows.values())

    def views_now(self) -> dict:
        heads = sorted(self.heads.items(), key=lambda item: item[0])
        live = {key[1:]: json.loads(value) for key, value in heads if key[0] == "live"}
        status = [
            dict(workflow=w, row_key=k, last_value=json.loads(value), valid=(w, k) in live)
            for (kind, w, k), value in heads
            if kind == "standing"
        ]
        finals, pending = [], []
        for (kind, w, k), value in heads:
            if kind == "bindings":
                bound = BINDING.validate_python(value)
                row = dict(workflow=w, row_key=k, value=json.loads(bound.value))
                (pending if bound.status == "pending" else finals).append(row)
        measures: dict[tuple[str, str], dict[str, int]] = {}
        for (kind, measure, k), value in heads:
            if kind == "balances" and not k.startswith("release:"):
                measures.setdefault(tuple(k.split("/", 1)), {})[measure] = value
        pools, counters = [], []
        for (name, key), found in measures.items():
            used = found.get("used", 0)
            if name in self.app.counters:
                counters.append(dict(counter=name, counter_key=key, n=used))
            elif name in self.app.pools:
                pool = self.app.pools[name]
                limit = pool.limit if isinstance(pool.limit, int) and not pool.sampled else found.get("limit")
                if limit is not None:
                    row = dict(pool=name, pool_key=key, pool_limit=limit, used=used, held=found.get("held", 0))
                    pools.append(row | dict(available=limit - used))
        waiting = []
        for (kind, _, _), value in heads:
            if kind == "waiting":
                w = WAITING.validate_python(value)
                row = dict(workflow=w.owner[0], row_key=w.owner[1], action=w.action, action_key=w.action_key)
                waiting.append(row | dict(reason=w.reason, name=w.name, needs=w.needs, place=w.place))
        return dict(
            decision_status=status,
            final_outputs=finals,
            pending_decisions=pending,
            pool_balances=pools,
            counter_values=counters,
            waiting_requests=waiting,
            unknown_outcomes=[{k: v for k, v in row.items() if k != "operation"} for row in self.unknown()],
        )


class Line:
    """One worker's connection, as deliver() uses it."""

    def __init__(self, host: Host):
        self.host, self.frame, self.owner = host, None, ""

    async def send(self, raw: bytes):
        self.frame = decode(raw, "act", "observe", "inquire")

    async def recv(self) -> bytes:
        app, pin = self.host.app, self.frame
        assert pin is not None
        if pin.HasField("observe"):
            query = pin.observe.query
            provider = app.observables[query.name]
            outcome = await call_provider(provider, *provider.args.validate_json(query.args, strict=True))
            self.note(outcome, "asked", self.owner, query.name, query.args)
        elif pin.HasField("act"):
            act = pin.act
            outcome = await perform(app, pin)
            self.note(outcome, "sent" if act.HasField("target") else "undone", act.owner, act.action, act.key)
        else:
            act = pin.inquire
            outcome = await inquire(app, pin)
            self.note(outcome, "looked up", act.owner, act.action, act.key)
        return reply(pin, outcome=outcome)

    def note(self, outcome: pb.Outcome, what: str, owner: str, name: str, args: str):
        kind = next(name for name in ("result", "refusal", "unknown", "retryable") if outcome.HasField(name))
        self.host.note(what, owner, name, None, args, outcome=kind, answer=getattr(outcome, kind))


# --- The log. Each line is "<time> + <view> field=value ..." to set a row, or "-" to remove it.

LINE = re.compile(r"(\d+)\s+(?:([+-])\s*(\w+)|settle\s+(\w+)\s+(\S+))\s*(.*)")
FIELD = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|\[[^\]]*\]|\{[^}]*\}|\S+)\s*')


def value_of(host: Host, text: str):
    if re.fullmatch(r"@\d+", text):
        return host.at(int(text[1:])).isoformat()
    try:
        return json.loads(text)
    except ValueError:
        return text


def parse(host: Host, log: str):
    """Yield (time, line number, action) in the order written. Times cannot go back."""
    last = 0
    for number, text in enumerate(log.split("\n"), 1):
        text = re.sub(r"(^|\s)#.*", "", text).strip()
        if not text:
            continue

        def fail(message, number=number):
            return LessonError("log", number, message)

        found = LINE.fullmatch(text)
        if not found:
            raise fail("Write a line as: 3 + view field=value, or 3 - view key=value")
        time, sign, name, action, key, rest = found.groups()
        time = int(time)
        if time < last:
            raise fail("Times go up from one line to the next.")
        last = time
        if FIELD.sub("", rest).strip():
            raise fail(f"This part is not field=value: {FIELD.sub('', rest).strip()}")
        row = {k: value_of(host, v) for k, v in FIELD.findall(rest)}
        if action:
            if action not in host.app.actions:
                raise fail(f"There is no action called {action}.")
            yield (
                time,
                number,
                lambda a=action, k=key, r=row: host.settle_by_hand(a, k, r.get("receipt"), r.get("refusal")),
            )
            continue
        view = host.views.get(name)
        if view is None:
            raise fail(f"There is no view called {name}. The program has {', '.join(host.views)}.")
        if view.key not in row:
            raise fail(f"A row of {name} needs its key, {view.key}.")
        if sign == "+":
            for missing in view.model.model_fields.keys() - row.keys():
                if view.model.model_fields[missing].is_required():
                    raise fail(f"A row of {name} needs {missing}.")
        yield time, number, lambda v=view, r=row, s=sign: host.set_row(v, str(r[v.key]), r if s == "+" else None)


def line_of(exc: BaseException) -> int | None:
    lines = [frame.lineno for frame in traceback.extract_tb(exc.__traceback__) if frame.filename == "lesson.py"]
    return exc.lineno if isinstance(exc, SyntaxError) else lines[-1] if lines else None


class Run:
    """One program on one log. It can stop at a question for the reader and go on later."""

    def __init__(self, loaded: Engine, program: str, log: str, end: int, minutes: float, replies: dict):
        self.key = (program, log, end, minutes)
        self.loaded, self.program, self.log, self.end = loaded, program, log, end
        self.unit = timedelta(minutes=minutes)
        self.questions = Questions(dict(replies))
        self.times: list[dict] = []
        self.host: Host | None = None
        self.app: App | None = None
        self.task = asyncio.create_task(self.play())

    async def play(self):
        module = sys.modules["lesson"] = ModuleType("lesson")
        You.questions = self.questions
        exec(compile(self.program, "lesson.py", "exec"), module.__dict__)
        app = self.app = next((value for value in vars(module).values() if isinstance(value, App)), None)
        if app is None:
            raise LessonError("program", None, "The program needs an App.")
        for observable in app.observables.values():
            # A reader can think for longer than a model may.
            object.__setattr__(observable, "timeout_ms", max(observable.timeout_ms, 86_400_000))
        host = self.host = Host(app, self.loaded, unit=self.unit)
        steps = list(parse(host, self.log))
        self.end = max([self.end, *(time for time, _, _ in steps)])
        for time in range(self.end + 1):
            for at, number, change in steps:
                if at == time:
                    try:
                        change()
                    except ValueError as exc:
                        raise LessonError("log", number, str(exc)) from exc
            await host.step(time)
            self.times.append(host.views_now())

    async def result(self) -> dict:
        """Go on until the end or the next question."""
        asked = asyncio.create_task(self.questions.asked.wait())
        await asyncio.wait([self.task, asked], return_when=asyncio.FIRST_COMPLETED)
        asked.cancel()
        if self.task.done():
            try:
                self.task.result()
            except LessonError as exc:
                return {"error": exc.message, "line": exc.line, "where": exc.where}
            except Exception as exc:
                return {"error": f"{type(exc).__name__}: {exc}", "line": line_of(exc), "where": "program"}
        assert self.host and self.app
        question, times = self.questions.open, self.times
        if question:
            question, times = question | {"time": self.host.time}, [*times, self.host.views_now()]
        agents = [name for name, loop in self.app.loops.items() if isinstance(loop.body, Steps)]
        return {"times": times, "trace": self.host.trace, "asked": question, "end": self.end, "agents": agents}

    def answers(self, key: tuple, replies: dict) -> dict | None:
        """The reply to the open question, if a job is this run with nothing else changed."""
        question = self.questions.open
        if question is None or self.task.done() or key != self.key:
            return None
        known = self.questions.replies
        return (
            replies.get(question["key"])
            if {k: v for k, v in replies.items() if k != question["key"]} == known
            else None
        )


paused: Run | None = None


async def run(load, program: str, log: str, end: int = 0, minutes: float = 1, replies: dict | None = None) -> dict:
    """Run a program on a log. The result has the views at each time and everything that ran.

    replies holds what the reader said when playing the model. The run stops at the first question
    without a reply and returns it as asked. A job that adds only that reply continues the same run.
    load() returns an engine.
    """
    global paused
    replies, current = replies or {}, paused
    if current and (reply := current.answers((program, log, end, minutes), replies)):
        current.questions.resume(reply)
    else:
        if current:
            current.task.cancel()
        current = Run(load(), program, log, end, minutes, replies)
    found = await current.result()
    paused = current if found.get("asked") else None
    return found
