"""Run Python functions for the Rust core, which decides what happens next.

The host owns the socket, the types and the stack. Every step of the core returns before the host waits
or runs a callback. A callback that asks for something drives the session itself until the answer is
there, so a nested callback runs on top of its caller, and the Python stack is the stack of the job.
Frames pass through as bytes. sdk-core/proto/README.md has the rules of the exchange.
"""

import inspect
import logging
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from types import GenericAlias
from typing import Any, Concatenate, NoReturn, get_type_hints, overload

from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel, TypeAdapter
from websockets.exceptions import ConnectionClosed, ConnectionClosedOK
from websockets.sync.client import ClientConnection, connect

from . import _native, declarations
from .actions import BoundAction, EffectRefused, EffectUnknown, Handler, Policy, require_plain
from .codec import encode, from_epoch_ms, to_epoch_ms
from .decisions import BoundDecision, Decider

log = logging.getLogger(__name__)


class RequestRejected(Exception):
    """The core refused a request and nothing changed. The callback can catch this and go on."""

    def __init__(self, rejected: pb.Rejected):
        self.code = rejected.code
        super().__init__(f"{_name(pb.Rejected.Code, rejected.code)}: {rejected.message}")


class SessionClosed(Exception):
    """The core ended the session."""

    def __init__(self, closed: pb.Closed):
        self.code = closed.code if closed.code in pb.Closed.Code.values() else pb.Closed.CODE_INTERNAL
        super().__init__(f"{_name(pb.Closed.Code, self.code)}: {closed.message}")


class _Stop(BaseException):
    """Unwinds a callback that cannot go on, past any `except Exception` in its code.

    A callback that catches it anyway gets it again from its context, and its result does not count.
    """


@dataclass(frozen=True)
class View[M: BaseModel]:
    """A view that the artifact declares, and the model of its rows."""

    name: str
    model: type[M]


class Function[**P, R]:
    """A callback with the types of its arguments and result, which its annotations give."""

    def __init__(self, body: "Callable[Concatenate[Context, P], R]", *, takes_row: bool):
        require_plain(body)
        self.name: str = getattr(body, "__name__", "")
        self.body, self.takes_row = body, takes_row
        hints = get_type_hints(body)
        types = [hints[name] for name in list(inspect.signature(body).parameters)[1:]]
        if takes_row and len(types) != 1:
            raise TypeError("a workflow takes its context and one row")
        arguments: Any = GenericAlias(tuple, tuple(types))
        self.arguments: TypeAdapter[Any] = TypeAdapter(arguments)
        self.result: TypeAdapter[Any] = TypeAdapter(hints["return"])

    def run(self, ctx: "Context", raw: str) -> str:
        """Call the function with JSON, and return the canonical JSON of its result."""
        args: Any = self.arguments.validate_json(f"[{raw}]" if self.takes_row else raw, strict=True)
        return encode(self.result, self.body(ctx, *args))


class Worker:
    """The callbacks for the functions of an artifact.

        worker = Worker()

        @worker.compute
        def price(ctx: Context, zone: str) -> int: ...

        worker.serve(artifact, "ws://127.0.0.1:8888/connect")

    The name of a callback is the name of its function in the artifact. An action or a decision
    is bound by its declaration:

        worker.action(BOOK, apply=book, lookup=find, rules=lambda order: [TRUCKS.take("all", order.boxes)])

        @worker.decision(CLAIM, rules=lambda request: [SEATS.take(request.hall, 1)])
        def claim(ctx: ReadContext, request: Request) -> Proposal[str]: ...
    """

    def __init__(self):
        self.functions: dict[str, Function] = {}
        self.decisions: dict[str, BoundDecision] = {}
        self.actions: dict[str, BoundAction] = {}

    def compute[**P, R](self, body: "Callable[Concatenate[Context, P], R]") -> Function[P, R]:
        """Bind a compute, which takes the arguments of its caller."""
        return self._bind(Function(body, takes_row=False))

    def workflow[**P, R](self, body: "Callable[Concatenate[Context, P], R]") -> Function[P, R]:
        """Bind a workflow, which takes a row of its view."""
        return self._bind(Function(body, takes_row=True))

    def decision[I: BaseModel, O](
        self, decision: declarations.Decision[I, O], *, rules: Policy[I] | None = None
    ) -> Callable[[Decider[I, O]], Decider[I, O]]:
        """Bind the code of a decision. It needs rules exactly if the declaration has limited_by.

        The function returns the result, or a Proposal if there are rules or somebody has to approve.

        Args:
            rules: Says what a row takes from the pools. It is a pure function of the row.
        """

        def bind(body: Decider[I, O]) -> Decider[I, O]:
            self._require_unbound(decision.name)
            self.decisions[decision.name] = BoundDecision(decision, body, rules)
            return body

        return bind

    def action[T, R](
        self,
        action: declarations.Action[T, R],
        *,
        apply: Handler[T, R],
        lookup: Handler[T, R] | None = None,
        rules: Policy[T] | None = None,
    ) -> None:
        """Bind the code of an action. It needs lookup and rules exactly if the declaration has their settings.

        Args:
            apply: Makes the change and returns the receipt. It raises EffectRefused only if the change
                did not happen and never will. After any other exception or a timeout nobody knows, and
                the request is not sent again.
            lookup: Finds out what became of an unknown request. It raises EffectUnknown to be asked again.
            rules: Says what a target takes from the pools. It is a pure function of the target.
        """
        if action.name in self.actions:
            raise ValueError(f"action {action.name} already has handlers")
        self.actions[action.name] = BoundAction(action, apply, lookup, rules)

    def _bind[**P, R](self, function: Function[P, R]) -> Function[P, R]:
        self._require_unbound(function.name)
        self.functions[function.name] = function
        return function

    def _require_unbound(self, name: str) -> None:
        if name in self.functions or name in self.decisions:
            raise ValueError(f"{name} already has a callback")

    def serve(self, artifact: bytes, url: str) -> None:
        """Serve one connection until the runtime closes it normally. Anything else raises."""
        session, raw = _native.open(artifact)
        opened = pb.Output.FromString(raw)
        if session is None:
            raise SessionClosed(opened.closed)
        try:
            with connect(url, max_size=8 << 20) as socket:
                _Connection(self, session, socket).serve(opened)
        finally:
            session.close()


class ReadContext:
    """What a decision can ask for while it runs. It only reads."""

    def __init__(self, connection: "_Connection", token: int):
        self._connection, self._token = connection, token

    @overload
    def read[M: BaseModel](self, source: View[M] | declarations.View[M], key: str) -> M | None: ...
    @overload
    def read[O](self, source: declarations.Decision[Any, O], key: str) -> O | None: ...
    def read(self, source: Any, key: str) -> Any:
        """Get the row of a view or the result of a decision at this key, or None if there is none."""
        decided = isinstance(source, declarations.Decision)
        read = pb.Read(token=self._token, source=f"@{source.name}" if decided else source.name, key=key)
        answer = self._connection.request(self._token, pb.Input(read=read))
        if not answer.HasField("value"):
            return None
        if decided:
            return TypeAdapter(source.output).validate_json(answer.value, strict=True)
        model = source.row if isinstance(source, declarations.View) else source.model
        return model.model_validate_json(answer.value, strict=True)


class Context(ReadContext):
    """What a workflow or a compute can ask for while it runs."""

    def read_at(self) -> datetime:
        """The time of this run in UTC. It is the same for every read and does not move during the run.

        Time alone does not start another run. Use sleep_until for that.
        """
        answer = self._connection.request(self._token, pb.Input(clock=pb.Clock(token=self._token)))
        return from_epoch_ms(answer.read_at_ms)

    def sleep_until(self, when: datetime) -> None:
        """Go on once this time has come. It needs a timezone.

        If it is still ahead, this run ends and a later one starts from the top.
        """
        sleep = pb.Sleep(token=self._token, deadline_ms=to_epoch_ms(when))
        self._connection.request(self._token, pb.Input(sleep=sleep))

    def call[**P, R](self, function: Function[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Ask a compute. Equal calls within one job share an answer."""
        return self._call(function, args, kwargs, freeze=False)

    def freeze[**P, R](self, function: Function[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Ask a compute once, and keep its first answer to these arguments for good.

        Later changes to what it read do not reach the caller. A compute that commits cannot be frozen.
        """
        return self._call(function, args, kwargs, freeze=True)

    def _call(self, function: Function[..., Any], args: tuple, kwargs: dict[str, Any], *, freeze: bool) -> Any:
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        if self._connection.functions.get(function.name) is not function:
            raise LookupError(f"{function.name} belongs to another worker")
        question = encode(function.arguments, args)
        call = pb.Call(token=self._token, fn=function.name, args=question, freeze=freeze)
        answer = self._connection.request(self._token, pb.Input(call=call))
        # A call always has a value, which can be the text null. No text at all is invalid JSON.
        return function.result.validate_json(answer.value, strict=True)

    def commit[T, R](self, action: declarations.Action[T, R], target: T) -> "Effect[R]":
        """Ask for an action once, for good. The same request from a later run is still one request.

        This only declares the request. A worker calls the service in a job of its own.
        """
        bound = self._connection.actions.get(action.name)
        if bound is None or bound.action is not action:
            raise LookupError(f"action {action.name} belongs to another worker")
        declare = pb.Declare(token=self._token, action=action.name, target=encode(bound.target, target))
        answer = self._connection.request(self._token, pb.Input(declare=declare))
        return Effect(self, bound.receipt, answer.handle)

    def await_all[R](self, effects: "Iterable[Effect[R]]") -> list[R]:
        """Wait for several requests at once, and get their receipts in the same order.

        If one is not there yet, this run ends and a later one starts from the top. The first failure in
        this order is raised as in Effect.await_result, and the other requests still stand.
        """
        waiting = list(effects)
        if any(effect._ctx is not self for effect in waiting):
            raise LookupError("an effect belongs to the run that asked for it")
        wait = pb.Wait(token=self._token, handles=[effect._handle for effect in waiting])
        answer = self._connection.request(self._token, pb.Input(wait=wait))
        if answer.HasField("refusal"):
            raise EffectRefused(answer.refusal)
        if answer.HasField("unknown"):
            raise EffectUnknown(answer.unknown)
        receipts = zip(waiting, answer.results, strict=True)
        return [effect._receipt.validate_json(receipt, strict=True) for effect, receipt in receipts]


class Effect[R]:
    """A request for an action. It belongs to one run of a callback."""

    def __init__(self, ctx: Context, receipt: TypeAdapter[R], handle: int):
        self._ctx, self._receipt, self._handle = ctx, receipt, handle

    def await_result(self) -> R:
        """Get the receipt. If it is not there yet, this run ends and a later one starts from the top.

        Raises:
            EffectRefused: Nothing happened. Catch it and return another result.
            EffectUnknown: Nobody knows whether it happened. Let it propagate, and the workflow pauses.
        """
        (receipt,) = self._ctx.await_all([self])
        return receipt


class _Connection:
    """One session on one socket.

    `failure` is what ended the session, and the first one stands. From then on the callbacks that
    remain only unwind, and the core gets no more input.
    """

    def __init__(self, worker: Worker, session: _native.Session, socket: ClientConnection):
        self.functions, self.decisions, self.actions = worker.functions, worker.decisions, worker.actions
        self.session, self.socket = session, socket
        self.failure: BaseException | None = None
        # The callbacks that were told to unwind and have not ended yet.
        self.stopped: set[int] = set()

    def serve(self, opened: pb.Output) -> None:
        with suppress(_Stop):
            output = self._drive(opened)
            while output.WhichOneof("transfer") == "idle":
                output = self._advance(pb.Input(frame=self._receive()))
            raise RuntimeError(f"the core ended a job with {output.WhichOneof('transfer')}")
        if self.failure is not None and not isinstance(self.failure, ConnectionClosedOK):
            raise self.failure

    def request(self, token: int, operation: pb.Input) -> pb.Resume:
        """Ask for the callback with this token, and return the answer."""
        output = self._advance(operation)
        transfer = output.WhichOneof("transfer")
        match transfer:
            case "rejected" if output.rejected.code == pb.Rejected.CODE_STOPPED:
                raise _Stop
            case "rejected":
                raise RequestRejected(output.rejected)
            case "resume" if output.resume.token == token:
                return output.resume
            case "unwind" if output.unwind.token == token:
                self.stopped.add(token)
                raise _Stop
        self._end(RuntimeError(f"the core answered callback {token} with {transfer}"), pb.Abort.REASON_HOST_FAILED)

    def _advance(self, operation: pb.Input) -> pb.Output:
        """Give the core an operation, and go on until it returns control to the code that asked.

        A rejection of the operation goes back to that code. Any other error ends the session here,
        before the callbacks that wait further down the stack unwind.
        """
        if self.failure is not None:
            raise _Stop
        try:
            output = self._step(operation)
            return output if output.WhichOneof("transfer") == "rejected" else self._drive(output)
        except _Stop:
            raise
        except Exception as error:  # noqa: BLE001
            self._end(error, pb.Abort.REASON_HOST_FAILED)
        except BaseException as error:  # noqa: BLE001
            # An interrupt or an exit.
            self._end(error, pb.Abort.REASON_CANCELLED)

    def _drive(self, output: pb.Output) -> pb.Output:
        while True:
            transfer = output.WhichOneof("transfer")
            if transfer == "closed":
                self.failure = SessionClosed(output.closed)
                self._send_last(output.frames)
                raise _Stop
            for frame in output.frames:
                self._send(frame)
            match transfer:
                case "await_reply":
                    output = self._step(pb.Input(frame=self._receive()))
                case "run":
                    output = self._execute(output.run)
                case "policy":
                    output = self._evaluate(output.policy)
                case "provider":
                    result = self._bound(output.provider.name).perform(output.provider)
                    output = self._step(pb.Input(provider_result=result))
                case "rejected":
                    raise RequestRejected(output.rejected)
                case _:
                    return output

    def _execute(self, run: pb.Run) -> pb.Output:
        """Run a callback to its end, and tell the core how it ended."""
        if run.fn not in self.functions and run.fn not in self.decisions:
            raise LookupError(f"no callback for {run.fn}")
        ending = None
        try:
            ending = self._call(run)
        except _Stop:
            pass
        except Exception as error:
            if self.failure is None and run.token not in self.stopped:
                if isinstance(error, EffectUnknown):
                    output = self._step(pb.Input(pause=pb.Pause(token=run.token)))
                    # The core refuses if it never gave this callback an unknown outcome. Then the error stands.
                    if output.WhichOneof("transfer") != "rejected":
                        return output
                raise
            # What stopped the callback came first, so it stands.
            log.exception("Cleanup in %s failed", run.fn)
        if self.failure is not None:
            raise _Stop
        if run.token in self.stopped:
            self.stopped.remove(run.token)
            return self._step(pb.Input(unwound=pb.Unwound(token=run.token)))
        return self._step(ending)

    def _call(self, run: pb.Run) -> pb.Input:
        """Run the user's code, and describe what it returned."""
        if decision := self.decisions.get(run.fn):
            return pb.Input(decide=decision.run(ReadContext(self, run.token), run.token, run.args))
        result = self.functions[run.fn].run(Context(self, run.token), run.args)
        return pb.Input(complete=pb.Complete(token=run.token, result=result))

    def _evaluate(self, run: pb.RunPolicy) -> pb.Output:
        """Run a policy, and give the core its rules."""
        if run.observation:
            raise LookupError(f"no policy for observation {run.name}")
        bound = self.decisions[run.name] if run.decision else self._bound(run.name)
        rules = bound.rules(run.payload)
        return self._step(pb.Input(policy_result=pb.PolicyResult(token=run.token, rules=rules)))

    def _bound(self, name: str) -> BoundAction:
        if name not in self.actions:
            raise LookupError(f"no handlers for action {name}")
        return self.actions[name]

    def _step(self, operation: pb.Input) -> pb.Output:
        return pb.Output.FromString(self.session.step(operation.SerializeToString()))

    def _end(self, error: BaseException, reason: int) -> NoReturn:
        if self.failure is None:
            self.failure = error
            try:
                output = self._step(pb.Input(abort=pb.Abort(reason=reason)))
            except Exception:
                # A panic has already taken the session.
                log.exception("Could not abort the session")
            else:
                self._send_last(output.frames)
        raise _Stop

    def _send(self, frame: bytes) -> None:
        try:
            self.socket.send(frame)
        except (ConnectionClosed, OSError) as error:
            self._end(error, pb.Abort.REASON_CANCELLED)

    def _send_last(self, frames: Iterable[bytes]) -> None:
        """Try to send what the core has to say about the end. The reason for the end stands either way."""
        with suppress(ConnectionClosed, OSError):
            for frame in frames:
                self.socket.send(frame)

    def _receive(self) -> bytes:
        try:
            message = self.socket.recv()
        except (ConnectionClosed, OSError) as error:
            self._end(error, pb.Abort.REASON_CANCELLED)
        if not isinstance(message, bytes):
            raise TypeError("the runtime sent a text message")
        return message


def _name(codes: Any, code: int) -> str:
    return codes.Name(code) if code in codes.values() else str(code)
