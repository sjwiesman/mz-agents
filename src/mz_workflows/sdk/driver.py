"""Hold one session of the Rust core and carry its answers back to the code that asked.

    driver = Driver(app.bindings)
    driver.hello                                    the frames to send first
    driver.receive(raw, call_budget=128)            Run(token=1, fn="quote", args=...)
    driver.advance(pb.Input(read=...))              Resume(token=1, value='{"price":4}')

Frames of the runtime pass through as bytes. Only the core reads them. No call into the core is active
while user code runs or the worker waits.
"""

import logging
import os
import traceback
from collections.abc import Callable, Sequence

from mz_workflows.sdk.export import Bindings
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_host import _native, host_pb2 as pb

log = logging.getLogger(__name__)

# What the core can answer while the session goes on. The type says who has control.
type Transfer = pb.Idle | pb.AwaitReply | pb.Run | pb.Resume | pb.Unwind | pb.RunPolicy | pb.RunProvider
type Step = tuple[Sequence[bytes], Transfer]


class Blocked(BaseException):
    """Unwinds a call that cannot go on, past any `except Exception` in the user's code.

    Code that catches it anyway gets it again from the next use of its context.
    """


class Declined(Exception):
    """The run of an agent cannot ask for this. The model hears why, and the run goes on."""


class Rejected(ProtocolError):
    """The core refused an operation and nothing changed."""

    def __init__(self, rejected: pb.Rejected):
        super().__init__(rejected.message)
        self.code = rejected.code


def blame(error: Exception) -> str:
    """The type of an error and the line that raised it. The message can hold data, so only the log has it."""
    frames = traceback.extract_tb(error.__traceback__)
    # Name the user's own line, even if the error comes from a library below it.
    own = [f for f in frames if not any(part in f.filename for part in ("mz_workflows", "site-packages"))]
    where = (own or frames)[-1:]
    at = "".join(f" at {os.path.basename(f.filename)}:{f.lineno} in {f.name}" for f in where)
    return type(error).__name__ + at


class Driver:
    """One session, which runs one job at a time. code identifies what the worker runs.

    User code runs in a greenlet, so that a plain ctx.rows(view)[key] can wait. `switch` hands frames to the worker
    and says whether the core waits for a reply, which it then returns.

    An error of the user's code goes to the engine as a failure of that call. With rethrow it ends the
    session and goes to the caller, which is a test in the same process.
    """

    def __init__(self, app: Bindings, *, code: str = "", rethrow: bool = False):
        session, raw = _native.open(app.artifact)
        opened = pb.Output.FromString(raw)
        if session is None:
            raise ProtocolError(opened.closed.message)
        self.app, self.session, self.rethrow = app, session, rethrow
        self.hello: list[bytes] = list(opened.frames)
        self.switch: Callable[[Sequence[bytes], bool], str | bytes | None]
        # The calls that were told to unwind and have not ended yet.
        self.stopped: set[int] = set()
        # Why the session is over. An exception would keep the frames of the user's code alive.
        self.closed: str | None = None
        # Hears that a job has ended well, before anybody sends its last frames.
        self.done: Callable[[], None] = lambda: None
        # What the core has to tell the runtime about that.
        self.last: list[bytes] = []
        if code:
            who = pb.Introduce(language="python", code=code)
            self.hello = list(self.step(pb.Input(introduce=who))[0])
        # Sent when the worker is about to stop. It can go out in the middle of a job, when the core is busy.
        [self.leave] = self.step(pb.Input(leave=pb.Leave()))[0]

    def step(self, operation: pb.Input) -> Step:
        """Give the core one input, and return its frames and transfer. It raises unless the core goes on."""
        if self.closed is not None:
            raise ProtocolError(self.closed)
        output = pb.Output.FromString(self.session.step(operation.SerializeToString()))
        transfer = output.WhichOneof("transfer")
        assert transfer is not None, "the core always says who has control"
        match transfer:
            case "closed":
                self.closed, self.last = output.closed.message, list(output.frames)
                raise ProtocolError(self.closed)
            case "rejected" if output.rejected.code == pb.Rejected.CODE_STOPPED:
                raise Blocked()
            case "rejected" if output.rejected.code == pb.Rejected.CODE_DECLINED:
                raise Declined(output.rejected.message)
            case "rejected":
                raise Rejected(output.rejected)
            case "idle":
                self.done()
        return output.frames, getattr(output, transfer)

    def receive(self, raw: str | bytes | None, call_budget: int | None = None) -> Step:
        """Give the core a frame of the runtime. Only an assignment has a budget."""
        if not isinstance(raw, bytes):
            error = ProtocolError("missing lookup response" if raw is None else "expected a binary frame")
            self.fail(error, str(error))
            raise error
        return self.step(pb.Input(frame=raw, call_budget=call_budget))

    def advance(self, operation: pb.Input) -> Transfer:
        """Give the core an operation, and go on until a call has control or the job is over.

        This runs in the greenlet of the user's code, so an error goes to the code that asked.
        """
        frames, transfer = self.step(operation)
        while True:
            waits = isinstance(transfer, pb.AwaitReply)
            reply = self.switch(frames, waits) if waits or frames else None
            if waits:
                frames, transfer = self.receive(reply)
            elif isinstance(transfer, pb.RunPolicy):
                frames, transfer = self._evaluate(transfer)
            else:
                return transfer

    def _evaluate(self, run: pb.RunPolicy) -> Step:
        """Run a policy on a fresh decoding, so that it sees its arguments as the runtime does.

        The core waits for the rules. If the policy fails, so does the call that needs them.
        """
        try:
            rules = self._rules(run)
            result = pb.PolicyResult(token=run.token, rules=rules.SerializeToString(deterministic=True))
            return self.step(pb.Input(policy_result=result))
        except Exception as error:
            if self.closed is not None or self.rethrow:
                self.fail(error, f"the rules of {run.name} failed")
                raise
            log.exception("The rules of %s failed", run.name)
            reason = f"the rules of {run.name} raised {blame(error)}"
            return self.step(pb.Input(fail=pb.Fail(token=run.token, reason=reason)))
        except BaseException as error:
            self.fail(error, f"the rules of {run.name} were interrupted")
            raise

    def _rules(self, run: pb.RunPolicy) -> Rules:
        args: tuple
        if run.decision:
            fn = self.app.functions[run.name]
            of, args = fn.rules, fn.arguments(run.payload)
        elif run.observation:
            observable = self.app.observables[run.name]
            of, args = observable.rules, observable.args.validate_json(run.payload, strict=True)
        else:
            action = self.app.actions[run.name]
            of, args = action.rules, (action.payload.validate_json(run.payload, strict=True),)
        rules = self.app.request_rules(of, *args)
        assert rules is not None, "the core asks only for the rules that the artifact declares"
        return rules

    def fail(self, error: BaseException, reason: str = "the invocation is closed"):
        """End the session at an error or a cancellation. The first reason stands.

        Do this before unwinding user code. The core then refuses whatever that code still asks for.
        """
        if self.closed is not None:
            return
        self.closed = reason
        failed = isinstance(error, Exception)
        abort = pb.Abort(reason=pb.Abort.REASON_HOST_FAILED if failed else pb.Abort.REASON_CANCELLED)
        try:
            output = pb.Output.FromString(self.session.step(pb.Input(abort=abort).SerializeToString()))
        except Exception:
            # A panic of the core has already released the session.
            log.exception("Could not abort the session")
        else:
            self.last = list(output.frames)

    def close(self):
        """Release the session."""
        self.session.close()
