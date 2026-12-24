"""Run one invocation as a state machine that a binding drives with plain data.

A binding runs the user's code and calls a command for everything that the code asks for. A command
stages facts and returns.

    core = Invocation(names, "quote", '{"zone":"west"}', read_at=12)
    core.root                                       Enter(call=1, fn="quote", args=...)
    core.read(1, "app.rates", "west")               None, so the runtime has to answer
    core.take()                                     the batch to send
    core.receive(frame)                             Row(payload='{"price":4}')
    core.complete(1, "12")                          Finished(count=2)
    core.take()                                     the last batch

Only `read`, `call`, `wait` and `leave_tool` can return None in place of an event. The binding then sends
every batch that `take` gives it and passes the reply to the last one to `receive`, which returns the
event. After any other command it sends what is staged, and there is no reply.

Calls and handles are numbers. Only the call on top of the stack can use a command. An error of a command
is the end of the invocation unless the user's code handles it. An error of `receive` always is, because
the runtime may have entered a call that the core has not. The core keeps only the message, and every later
command raises a new ProtocolError with it.

After Blocked, or once `sleep` or `pause` returns True, the call has to stop. `suspend` is then the only
command it can use, even if the user's code catches whatever the binding unwinds it with.
"""

from collections.abc import Mapping, Sequence
from dataclasses import replace

from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.application_pb2 import Function
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_core.batch import Batch
from mz_workflows_core.decision import check_final
from mz_workflows_core.events import (
    Answered,
    Blocked,
    Enter,
    Event,
    Finished,
    Left,
    Refused,
    Returned,
    Row,
    Unknown,
)
from mz_workflows_core.state import Call, Frame, Group, Handle, Question, Read, remember
from mz_workflows_core.tools import Effect, Scope, check_tool, identity


def _block(frame: Frame) -> Blocked:
    """Tell the binding that the call has to stop, and hold it to that."""
    frame.stopped = True
    return Blocked()


class Invocation:
    """The assigned call and everything it calls, at one timestamp.

    `budget` is how many further calls can run. The engine starts a later invocation at the next one.
    """

    def __init__(self, names: Names, fn: str, args: str, *, read_at: int = 0, budget: int = 128):
        function = names.functions.get(fn)
        if function is None:
            raise ProtocolError(f"unknown function: {fn}")
        self.names, self.read_at, self.budget = names, read_at, budget
        self.batch = Batch()
        self.stack: list[Frame] = []
        self.question: Question | None = None
        # Why the invocation is closed. An exception would keep the frames of the user's code alive.
        self.closed: str | None = None
        # Calls and handles share one sequence, so a number never means two things.
        self.ids = 0
        self.root = self._enter(Frame(self._id(), function, args))

    # Transport

    def take(self) -> pb.Batch | None:
        """The next batch to send."""
        return self.batch.take()

    def receive(self, frame: pb.Frame | None) -> Event:
        """Take the reply to the open question. The binding has checked which assignment it is for.

        Any error closes the invocation, even if the user's code catches it.
        """
        self._check_open()
        try:
            return self._receive(frame)
        except ProtocolError as error:
            self.close(str(error))
            raise
        except Exception:
            self.close()
            raise

    def _receive(self, frame: pb.Frame | None) -> Event:
        question = self.question
        if question is None:
            raise ProtocolError("nothing was asked")
        if frame is None:
            raise ProtocolError("missing lookup response")
        if frame.WhichOneof("message") != ("found" if isinstance(question, Call) else "values"):
            raise ProtocolError("unexpected message")
        self.question = None
        top = self.stack[-1]
        match question:
            case Read():
                remember(top.reads, (question.source, question.key), frame.values)
                return self._row(top, frame.values)
            case Call():
                return self._found(top, question, frame.found)
            case Group():
                return self._answers(top, question, frame.values)

    def close(self, reason: str = "the invocation is closed"):
        """Stop at an error or a cancellation. Nothing more is sent, whatever the user's code does as it unwinds.

        The first reason stands if this is called again.
        """
        if self.closed is None:
            self.closed = reason
        self.question = None
        self.stack.clear()
        self.batch = Batch()

    def stopped(self, call: int) -> bool:
        """Whether a call on the stack has to stop. A binding then unwinds its code again."""
        return any(frame.id == call and frame.stopped for frame in self.stack)

    # Reads and calls

    def read(self, call: int, source: str, key: str) -> Event | None:
        """Read a row of a view, or the result of a workflow or decision under "@" and its name."""
        frame = self._current(call)
        if source not in (*frame.grants.views, *("@" + name for name in frame.grants.outputs)):
            raise ProtocolError(f"undeclared view: add {source} to uses=")
        known = frame.reads.get((source, key))
        if known is not None:
            self.batch.emit(pb.Fact(reread=known.read_id))
            return self._row(frame, known)
        self._ask(pb.Fact(fetch=pb.Fetch(fn=frame.fn.name, source=source, key=key)), Read(source, key))
        return None

    def call(self, call: int, fn: str, args: str, *, freeze: bool = False) -> Event | None:
        """Ask a compute, or keep its first answer. Enter says that this invocation has to run it."""
        frame = self._current(call)
        if fn not in frame.grants.calls:
            raise ProtocolError(f"undeclared call: add {fn} to uses=")
        target = self.names.functions[fn]
        if freeze and (target.maintain or target.commit):
            raise ProtocolError(f"cannot freeze {fn}: it acts, so it has to keep reacting")
        known = None if freeze else frame.calls.get((fn, args))
        if known is not None:
            reference, value = known
            self.batch.emit(pb.Fact(repeat=reference))
            return Returned(value)
        request = pb.Lookup(caller=frame.fn.name, fn=fn, args=args, step=freeze)
        self._ask(pb.Fact(lookup=request), Call(fn, args, freeze))
        return None

    def clock(self, call: int) -> int:
        """When this invocation reads, in milliseconds."""
        if self._current(call).fn.HasField("decision"):
            raise ProtocolError("a decision cannot depend on the clock")
        return self.read_at

    def sleep(self, call: int, deadline_ms: int) -> bool:
        """Whether the call has to stop until this time."""
        if self.clock(call) >= deadline_ms:
            return False
        frame = self._current(call)
        frame.end.deadline_ms = deadline_ms
        frame.stopped = True
        return True

    # Actions and observations

    def authorize(self, call: int, action: str, kind: str, promote_after_ms: int | None = None):
        """Check a declaration before the binding evaluates the rules for it."""
        fn = self._current(call).grants
        if promote_after_ms is not None:
            if kind != "maintain" or action not in fn.commit:
                raise ProtocolError("promotion requires commit authority")
            if not 1 <= promote_after_ms <= MAX_NUMBER:
                raise ProtocolError("a promotion needs a positive delay")
        if action not in (fn.maintain if kind == "maintain" else fn.commit if kind == "commit" else ()):
            raise ProtocolError(f"unauthorized {kind}")

    def claim(self, call: int, action: str, kind: str, payload: str, promote_after_ms: int | None = None) -> int | None:
        """The handle of the equal request that this run of an agent has made before. None means to declare it.

        It raises Declined for a request that the run cannot make. Outside a tool every request is new.
        """
        self.authorize(call, action, kind, promote_after_ms)
        scope = self._current(call).scope
        if scope is None:
            return None
        key = identity(action, self.names.actions[action].identity, payload)
        known = scope.find(key, Effect(kind, payload, promote_after_ms))
        if known is None:
            return None
        if key not in scope.handles:
            scope.handles[key] = self.recall(call, known.answer)
        return scope.handles[key]

    def declare(
        self,
        call: int,
        action: str,
        kind: str,
        payload: str,
        *,
        promote_after_ms: int | None = None,
        rules: Rules | None = None,
    ) -> int:
        """Hold or commit a target. The handle stands for its receipt."""
        if self.claim(call, action, kind, payload, promote_after_ms) is not None:
            raise ProtocolError("the run has already made this request")
        declaration = pb.Declaration(
            action=action, kind=kind, payload=payload, promote_after_ms=promote_after_ms, rules=rules
        )
        number = self._handle(call, Handle(declaration=self.batch.emit(pb.Fact(declare=declaration))))
        scope = self._current(call).scope
        if scope is not None:
            key = identity(action, self.names.actions[action].identity, payload)
            scope.effects[key], scope.handles[key] = Effect(kind, payload, promote_after_ms), number
        return number

    def compensate(self, call: int, handle: int) -> int:
        """Reverse a commit that this call obtained itself."""
        forward = self._known(self._current(call), handle)
        if not forward.declaration or forward.answer is None or not forward.answer.acquired:
            raise ProtocolError("unearned compensation")
        return self._handle(call, Handle(declaration=self.batch.emit(pb.Fact(compensate=forward.declaration))))

    def observe(self, call: int, name: str, args: str) -> int:
        """A handle for the answer of an observable. Nothing is asked before a wait."""
        if name not in self._current(call).grants.observes:
            raise ProtocolError(f"unauthorized observation: add {name} to uses=")
        return self._handle(call, Handle(question=(name, args)))

    def recall(self, call: int, answer: pb.Answer) -> int:
        """A handle for an answer that an earlier step already waited for."""
        return self._handle(call, Handle(answer=answer))

    def answer(self, call: int, handle: int) -> pb.Answer | None:
        """What a handle of a call on the stack is known to have led to."""
        for frame in self.stack:
            if frame.id == call and handle in frame.handles:
                return frame.handles[handle].answer
        return None

    def questions(self, call: int, handles: Sequence[int]) -> tuple[tuple[str, str], ...]:
        """The name and arguments of each observation that a wait for these handles asks, once each.

        The binding evaluates their rules and passes them to `wait` in the same order.
        """
        return self._group(self._current(call), handles).questions

    def wait(self, call: int, handles: Sequence[int], rules: Sequence[Rules | None]) -> Event | None:
        """Wait for all handles together. Each distinct answer is asked for once."""
        frame = self._current(call)
        group = self._group(frame, handles)
        if len(rules) != len(group.questions):
            raise ProtocolError("expected the rules of each question")
        if not group.declarations and not group.questions:
            return self._outcome(frame, group.handles)
        observations = [
            pb.Query(name=name, args=args, rules=quoted)
            for (name, args), quoted in zip(group.questions, rules, strict=True)
        ]
        fetch = pb.Fetch(fn=frame.fn.name, effects=group.declarations, observations=observations)
        self._ask(pb.Fact(fetch=fetch), group)
        return None

    # Tools

    def enter_tool(self, call: int, tool: Function, effects: Mapping[str, Effect]):
        """Hold the call to the grants of one tool. effects is what the run has asked for so far."""
        frame = self._current(call)
        if frame.scope is not None:
            raise ProtocolError("a tool is already running")
        check_tool(self.names, frame.fn, tool)
        frame.scope = Scope(tool, dict(effects))

    def leave_tool(self, call: int) -> Event | None:
        """End the tool once everything that it asked for has an answer, so that later tools know how it went."""
        frame = self._current(call)
        if frame.scope is None:
            raise ProtocolError("no tool is running")
        group = replace(self._group(frame, tuple(frame.scope.handles.values())), leaves=True)
        if not group.declarations:
            return self._left(frame, frame.scope)
        self._ask(pb.Fact(fetch=pb.Fetch(fn=frame.fn.name, effects=group.declarations)), group)
        return None

    # The end of a call. Each returns the event of the caller, or Finished for the assigned call.

    def complete(self, call: int, result: str) -> Event:
        """End a workflow or compute with its result."""
        frame = self._current(call)
        if frame.fn.HasField("decision"):
            raise ProtocolError("a decision ends with a proposal")
        if frame.scope is not None:
            raise ProtocolError("a tool is still running")
        frame.end.result = result
        return self._end(frame, result)

    def decide(self, call: int, final: pb.Final) -> Event:
        """End a decision with its proposal."""
        frame = self._current(call)
        if not frame.fn.HasField("decision"):
            raise ProtocolError("only a decision ends with a proposal")
        check_final(self.names, frame.fn, final)
        frame.end.final.CopyFrom(final)
        if final.HasField("deadline_ms"):
            # Any time in the past means the same thing, and the wire has only positive times.
            frame.end.final.deadline_ms = max(final.deadline_ms, 1)
        return self._end(frame, final.result)

    def pause(self, call: int) -> bool:
        """Whether the call can stop until an unknown outcome is settled. It has to have seen one."""
        frame = self._current(call)
        if frame.doubted:
            frame.end.paused = frame.stopped = True
        return frame.doubted

    def suspend(self, call: int) -> Event:
        """End a call that cannot go on, for the reason that stopped it."""
        return self._end(self._top(call), None)

    # Transitions

    def _id(self) -> int:
        self.ids += 1
        return self.ids

    def _current(self, call: int) -> Frame:
        """The running call, if it can still go on."""
        frame = self._top(call)
        if frame.stopped:
            raise ProtocolError("the call has to stop")
        return frame

    def _check_open(self):
        if self.closed is not None:
            raise ProtocolError(self.closed)

    def _top(self, call: int) -> Frame:
        self._check_open()
        if self.question is not None:
            raise ProtocolError("a question is still open")
        if not self.stack or self.stack[-1].id != call:
            raise ProtocolError("the call is not running")
        return self.stack[-1]

    def _ask(self, fact: pb.Fact, question: Question):
        self.batch.emit(fact)
        self.batch.flush()
        self.question = question

    def _enter(self, frame: Frame) -> Enter:
        if any(other.fn.name == frame.fn.name and other.args == frame.args for other in self.stack):
            raise ProtocolError(f"{frame.fn.name} calls itself with the same arguments")
        self.stack.append(frame)
        return Enter(frame.id, frame.fn.name, frame.args)

    def _end(self, frame: Frame, value: str | None) -> Event:
        self.stack.pop()
        self.batch.emit(pb.Fact(end=frame.end))
        if frame.asked is None:
            self.batch.flush()
            return Finished(self.batch.count)
        caller = self.stack[-1]
        if value is None:
            return _block(caller)
        return self._returned(caller, frame.asked, frame.reference, value)

    @staticmethod
    def _row(frame: Frame, values: pb.Values) -> Event:
        if values.blocked:
            return _block(frame)
        return Row(values.payload if values.HasField("payload") else None)

    def _found(self, frame: Frame, call: Call, found: pb.Found) -> Event:
        if found.sealed:
            # Nothing repeats a sealed answer, so it needs no reference.
            if not call.freeze or not found.HasField("result"):
                raise ProtocolError("unexpected sealed answer")
            return Returned(found.result)
        # The runtime never sends an empty occurrence.
        if not found.reference.occurrence:
            raise ProtocolError("missing call reference")
        if found.HasField("result"):
            return self._returned(frame, call, found.reference, found.result)
        if self.budget == 0:
            # The engine starts a later run at this call, so a long computation continues there.
            self.batch.emit(pb.Fact(end=pb.End(gap=True)))
            return _block(frame)
        self.budget -= 1
        return self._enter(Frame(self._id(), self.names.functions[call.fn], call.args, call, found.reference))

    @staticmethod
    def _returned(frame: Frame, call: Call, reference: pb.Reference | None, value: str) -> Event:
        """A caller goes on with a live answer. It waits until the engine has sealed a frozen one."""
        if call.freeze:
            frame.end.step = True
            return _block(frame)
        assert reference is not None, "every call has a reference"
        remember(frame.calls, (call.fn, call.args), (reference, value))
        return Returned(value)

    def _handle(self, call: int, handle: Handle) -> int:
        frame, number = self._current(call), self._id()
        frame.handles[number] = handle
        return number

    @staticmethod
    def _known(frame: Frame, handle: int) -> Handle:
        if handle not in frame.handles:
            raise ProtocolError("handle belongs to a different execution")
        return frame.handles[handle]

    def _group(self, frame: Frame, handles: Sequence[int]) -> Group:
        # A dict keeps the first of equal members and their order.
        declarations: dict[int, None] = {}
        questions: dict[tuple[str, str], None] = {}
        for number in handles:
            handle = self._known(frame, number)
            if handle.answer is not None:
                continue
            if handle.question is not None:
                questions[handle.question] = None
            else:
                declarations[handle.declaration] = None
        return Group(tuple(handles), tuple(declarations), tuple(questions))

    def _answers(self, frame: Frame, group: Group, values: pb.Values) -> Event:
        """The members of a group are answered together. If one is missing, none of the others counts."""
        if (len(values.answers), len(values.observations)) != (len(group.declarations), len(group.questions)):
            raise ProtocolError("expected one answer for each member")
        if any(answer.WhichOneof("terminal") is None for answer in (*values.answers, *values.observations)):
            return _block(frame)
        receipts = dict(zip(group.declarations, values.answers, strict=True))
        observed = dict(zip(group.questions, values.observations, strict=True))
        for number in group.handles:
            handle = frame.handles[number]
            if handle.answer is None:
                handle.answer = observed[handle.question] if handle.question else receipts[handle.declaration]
        if frame.scope is not None:
            for key, number in frame.scope.handles.items():
                if answer := frame.handles[number].answer:
                    frame.scope.effects[key] = frame.scope.effects[key].answered(answer)
            if group.leaves:
                return self._left(frame, frame.scope)
        return self._outcome(frame, group.handles)

    @staticmethod
    def _outcome(frame: Frame, handles: Sequence[int]) -> Event:
        results: list[str] = []
        failure: Unknown | Refused | None = None
        for number in handles:
            handle = frame.handles[number]
            assert handle.answer is not None, "every handle has an answer by now"
            kind = handle.answer.WhichOneof("terminal")
            # A refusal hides a later unknown outcome, so the call has not looked at that one.
            if kind != "unknown" or not isinstance(failure, Refused):
                handle.seen = True
            if failure is not None:
                continue
            match kind:
                case "unknown":
                    frame.doubted = True
                    failure = Unknown(handle.answer.unknown)
                case "refusal":
                    failure = Refused(handle.answer.refusal, handle.question is not None)
                case _:
                    results.append(handle.answer.result)
        return failure or Answered(tuple(results))

    @staticmethod
    def _left(frame: Frame, scope: Scope) -> Left:
        frame.scope = None
        missed = [scope.effects[key] for key, number in scope.handles.items() if not frame.handles[number].seen]
        return Left(
            scope.effects,
            unknown=next((effect.unknown for effect in missed if effect.unknown is not None), None),
            refusal=next((effect.refusal for effect in missed if effect.refusal is not None), None),
        )
