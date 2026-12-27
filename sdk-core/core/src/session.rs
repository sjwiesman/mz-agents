//! One worker connection. It decodes every input, checks the frames and wraps what it sends.

use alloc::{borrow::ToOwned, boxed::Box, vec, vec::Vec};

use prost::Message as _;

use crate::application::Application;
use crate::invocation::Invocation;
use crate::proto::mz_workflows::host::{
    Closed, Idle, Input, Introduce, Output, Rejected, abort::Reason, closed, input::Operation,
    output::Transfer, rejected,
};
use crate::proto::mz_workflows_contracts::protocol::{Finish, Frame, Hello, Leave, frame::Message};
use crate::provider::Handler;
use crate::{Error, protocol_error, unexpected};

const PROTOCOL_VERSION: u32 = 7;
/// The runtime and its workers accept no larger message.
pub(crate) const MAX_FRAME: usize = 8 << 20;

/// A connection that runs one job at a time. Dropping it is all that closing it takes.
pub struct Session {
    app: Application,
    /// The last token given out. A session never uses one twice.
    last_token: i64,
    /// Whether the runtime has answered the hello.
    greeted: bool,
    /// The ID and the assignment of the open job, which each of its frames repeats. It has no message.
    pin: Option<Frame>,
    state: State,
}

enum State {
    Idle,
    Function(Box<Invocation>),
    Provider(Box<Handler>),
    Closed(Closed),
}

/// The first frame of a session. It names the application and the code behind it.
fn hello(app: &Application, who: Introduce) -> Vec<u8> {
    let hello = Hello {
        manifest: app.fingerprint.clone(),
        version: PROTOCOL_VERSION,
        language: who.language,
        code: who.code,
    };
    Frame {
        message: Some(Message::Hello(hello)),
        ..Default::default()
    }
    .encode_to_vec()
}

impl Session {
    /// Open a session for an artifact. The second value is always a serialized `Output`. It has the
    /// hello frame, or `Closed` if there is no session.
    pub fn open(artifact: &[u8]) -> (Option<Self>, Vec<u8>) {
        let app = match Application::open(artifact) {
            Ok(app) => app,
            Err(message) => {
                let closed = closed(closed::Code::InvalidArtifact, message);
                return (None, output(Vec::new(), Transfer::Closed(closed)));
            }
        };
        let hello = hello(&app, Introduce::default());
        let session = Self {
            app,
            last_token: 0,
            greeted: false,
            pin: None,
            state: State::Idle,
        };
        let opened = output(vec![hello], Transfer::Idle(Idle {}));
        (Some(session), opened)
    }

    /// Take one serialized `Input` and return the serialized `Output`.
    pub fn step(&mut self, input: &[u8]) -> Vec<u8> {
        if let State::Closed(closed) = &self.state {
            return output(Vec::new(), Transfer::Closed(closed.clone()));
        }
        let Ok(Input {
            operation: Some(operation),
            call_budget,
        }) = Input::decode(input)
        else {
            let message = "the input is not a known operation";
            return reject(0, rejected::Code::InvalidInput, message);
        };
        let token = token(&operation);
        if call_budget.is_some_and(|n| {
            n > 1024
                || !matches!(
                    (&self.state, &operation),
                    (State::Idle, Operation::Frame(_))
                )
        }) {
            return reject(
                token,
                rejected::Code::InvalidInput,
                "a budget of 0 to 1024 belongs on an assignment",
            );
        }
        match self.apply(operation, call_budget) {
            Ok((frames, transfer)) => output(frames, transfer),
            Err(Error::Rejected(code, message)) => reject(token, code, message),
            Err(Error::Declined(message)) => reject(token, rejected::Code::Declined, &message),
            Err(Error::Closed(code, message)) => self.close(code, message),
        }
    }

    fn apply(
        &mut self,
        operation: Operation,
        call_budget: Option<u32>,
    ) -> Result<(Vec<Vec<u8>>, Transfer), Error> {
        if let Operation::Abort(abort) = operation {
            return Err(match abort.reason() {
                Reason::Cancelled => {
                    Error::Closed(closed::Code::Cancelled, "the host cancelled the session")
                }
                _ => Error::Closed(closed::Code::HostFailed, "the host failed"),
            });
        }
        let (messages, transfer) = match &mut self.state {
            State::Idle => match operation {
                Operation::Frame(raw) => (Vec::new(), self.assign(&raw, call_budget)?),
                Operation::Introduce(who) if !self.greeted => {
                    let transfer = Transfer::Idle(Idle {});
                    return Ok((vec![hello(&self.app, who)], transfer));
                }
                Operation::Leave(_) => {
                    let leave = Frame {
                        message: Some(Message::Leave(Leave {})),
                        ..Default::default()
                    };
                    return Ok((vec![leave.encode_to_vec()], Transfer::Idle(Idle {})));
                }
                _ => return Err(unexpected("the session waits for an assignment")),
            },
            State::Function(invocation) => {
                let app = &self.app;
                let transfer = match operation {
                    Operation::Frame(raw) if invocation.is_waiting() => {
                        let reply = decode(&raw)?;
                        let pin = self.pin.as_ref().expect("an open job has a pin");
                        if reply.id != pin.id || reply.assignment != pin.assignment {
                            return Err(protocol_error("the reply is for another assignment"));
                        }
                        invocation.receive(app, reply.message)?
                    }
                    Operation::Read(read) => invocation.read(read)?,
                    Operation::Call(call) => invocation.call(app, call)?,
                    Operation::Declare(declare) => invocation.declare(app, declare)?,
                    Operation::Observe(request) => invocation.observe(app, request)?,
                    Operation::Wait(wait) => invocation.wait(app, wait)?,
                    Operation::PolicyResult(result) => invocation.policy_result(app, result)?,
                    Operation::Inspect(inspect) => invocation.inspect(inspect)?,
                    Operation::Compensate(request) => invocation.compensate(app, request)?,
                    Operation::EnterTool(enter) => invocation.enter_tool(app, enter)?,
                    Operation::LeaveTool(leave) => invocation.leave_tool(app, leave.token)?,
                    Operation::Clock(clock) => invocation.clock(clock.token)?,
                    Operation::Sleep(sleep) => invocation.sleep(sleep)?,
                    Operation::Complete(complete) => invocation.complete(complete)?,
                    Operation::Decide(decide) => invocation.decide(app, decide)?,
                    Operation::Pause(pause) => invocation.pause(pause.token)?,
                    Operation::Fail(fail) => invocation.fail(fail)?,
                    Operation::Unwound(unwound) => invocation.unwound(unwound.token)?,
                    _ => return Err(unexpected("a callback has control")),
                };
                let batches = invocation.batches.take().into_iter();
                let mut messages: Vec<_> = batches.map(Message::Batch).collect();
                if matches!(transfer, Transfer::Idle(_)) {
                    let count = invocation.batches.count;
                    messages.push(Message::Finish(Finish { count }));
                    self.last_token = invocation.last_token;
                }
                (messages, transfer)
            }
            State::Provider(handler) => match operation {
                Operation::ProviderResult(result) => {
                    let outcome = handler.outcome(result)?;
                    (vec![Message::Outcome(outcome)], Transfer::Idle(Idle {}))
                }
                _ => return Err(unexpected("a provider has control")),
            },
            State::Closed(_) => return Err(unexpected("the session is closed")),
        };
        let mut frames = Vec::new();
        for message in messages {
            let pin = self.pin.as_ref().expect("an open job has a pin");
            frames.push(encode(pin, message)?);
        }
        if matches!(transfer, Transfer::Idle(_)) {
            self.pin = None;
            self.state = State::Idle;
        }
        Ok((frames, transfer))
    }

    /// Open the job of an assignment. Once it has a pin, an error can reach the runtime.
    fn assign(&mut self, raw: &[u8], call_budget: Option<u32>) -> Result<Transfer, Error> {
        self.greeted = true;
        let frame = decode(raw)?;
        let message = match frame.message {
            Some(
                message @ (Message::Invoke(_)
                | Message::Act(_)
                | Message::Observe(_)
                | Message::Inquire(_)),
            ) => message,
            _ => return Err(protocol_error("the frame is not an assignment")),
        };
        let read_at_ms = frame
            .assignment
            .as_ref()
            .filter(|pin| pin.slot > 0 && pin.epoch > 0)
            .ok_or_else(|| protocol_error("the assignment has no valid ID"))?
            .epoch;
        self.pin = Some(Frame {
            id: frame.id,
            assignment: frame.assignment,
            message: None,
        });
        if let Message::Invoke(invoke) = message {
            let mut invocation = Invocation::new(self.last_token, read_at_ms, call_budget);
            let run = invocation.start(&self.app, invoke)?;
            self.state = State::Function(Box::new(invocation));
            return Ok(run);
        }
        self.last_token += 1;
        let (handler, run) = Handler::start(&self.app, self.last_token, message)?;
        self.state = State::Provider(Box::new(handler));
        Ok(Transfer::Provider(run))
    }

    /// End the session and drop what is staged. The runtime hears of a failure in an open job.
    fn close(&mut self, code: closed::Code, message: &'static str) -> Vec<u8> {
        let closed = closed(code, message);
        self.state = State::Closed(closed.clone());
        let mut frames = Vec::new();
        if let Some(pin) = self.pin.take()
            && code != closed::Code::Cancelled
        {
            frames.extend(encode(&pin, Message::Failure(message.to_owned())));
        }
        output(frames, Transfer::Closed(closed))
    }
}

fn encode(pin: &Frame, message: Message) -> Result<Vec<u8>, Error> {
    let frame = Frame {
        message: Some(message),
        ..pin.clone()
    };
    if frame.encoded_len() > MAX_FRAME {
        return Err(too_large());
    }
    Ok(frame.encode_to_vec())
}

fn decode(raw: &[u8]) -> Result<Frame, Error> {
    if raw.len() > MAX_FRAME {
        return Err(too_large());
    }
    Frame::decode(raw).map_err(|_| protocol_error("the frame is malformed"))
}

fn too_large() -> Error {
    Error::Closed(closed::Code::LimitExceeded, "a frame is too large")
}

fn token(operation: &Operation) -> i64 {
    match operation {
        Operation::Read(read) => read.token,
        Operation::Call(call) => call.token,
        Operation::Complete(complete) => complete.token,
        Operation::Unwound(unwound) => unwound.token,
        Operation::Declare(declare) => declare.token,
        Operation::Wait(wait) => wait.token,
        Operation::PolicyResult(result) => result.token,
        Operation::ProviderResult(result) => result.token,
        Operation::Pause(pause) => pause.token,
        Operation::Fail(fail) => fail.token,
        Operation::Observe(request) => request.token,
        Operation::Clock(clock) => clock.token,
        Operation::Sleep(sleep) => sleep.token,
        Operation::Decide(decide) => decide.token,
        Operation::Inspect(inspect) => inspect.token,
        Operation::Compensate(request) => request.token,
        Operation::EnterTool(enter) => enter.token,
        Operation::LeaveTool(leave) => leave.token,
        Operation::Frame(_)
        | Operation::Abort(_)
        | Operation::Introduce(_)
        | Operation::Leave(_) => 0,
    }
}

fn closed(code: closed::Code, message: &str) -> Closed {
    Closed {
        code: code.into(),
        message: message.to_owned(),
    }
}

fn reject(token: i64, code: rejected::Code, message: &str) -> Vec<u8> {
    let rejected = Rejected {
        token,
        code: code.into(),
        message: message.to_owned(),
    };
    output(Vec::new(), Transfer::Rejected(rejected))
}

fn output(frames: Vec<Vec<u8>>, transfer: Transfer) -> Vec<u8> {
    let transfer = Some(transfer);
    Output { frames, transfer }.encode_to_vec()
}
