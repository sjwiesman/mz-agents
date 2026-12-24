//! One worker connection. It decodes every input, checks the frames and wraps what it sends.

use alloc::{borrow::ToOwned, boxed::Box, vec, vec::Vec};
use core::mem;

use prost::Message as _;

use crate::application::Application;
use crate::invocation::{Invocation, unexpected};
use crate::proto::mz_workflows::host::{
    Closed, Idle, Input, Output, Rejected, abort::Reason, closed, input::Operation,
    output::Transfer, rejected,
};
use crate::proto::mz_workflows_contracts::protocol::{Finish, Frame, Hello, frame::Message};
use crate::{Error, protocol_error};

const PROTOCOL_VERSION: u32 = 5;
/// The runtime and its workers accept no larger message.
const MAX_FRAME: usize = 8 << 20;

/// A connection that runs one job at a time. Dropping it is all that closing it takes.
pub struct Session {
    app: Application,
    /// The last token given out. A session never uses one twice.
    last_token: i64,
    state: State,
}

enum State {
    Idle,
    Job(Box<Job>),
    Closed(Closed),
}

struct Job {
    /// The ID and the assignment, which every frame of the job repeats. It has no message.
    pin: Frame,
    invocation: Invocation,
}

impl Job {
    fn frame(&self, message: Message) -> Result<Vec<u8>, Error> {
        encode(&Frame {
            message: Some(message),
            ..self.pin.clone()
        })
    }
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
        let hello = Frame {
            message: Some(Message::Hello(Hello {
                manifest: app.fingerprint.clone(),
                version: PROTOCOL_VERSION,
            })),
            ..Default::default()
        };
        let session = Self {
            app,
            last_token: 0,
            state: State::Idle,
        };
        let opened = output(vec![hello.encode_to_vec()], Transfer::Idle(Idle {}));
        (Some(session), opened)
    }

    /// Take one serialized `Input` and return the serialized `Output`.
    pub fn step(&mut self, input: &[u8]) -> Vec<u8> {
        if let State::Closed(closed) = &self.state {
            return output(Vec::new(), Transfer::Closed(closed.clone()));
        }
        let Ok(Input {
            operation: Some(operation),
        }) = Input::decode(input)
        else {
            let message = "the input is not a known operation";
            return reject(0, rejected::Code::InvalidInput, message);
        };
        let token = token(&operation);
        match self.apply(operation) {
            Ok((frames, transfer)) => output(frames, transfer),
            Err(Error::Rejected(code, message)) => reject(token, code, message),
            Err(Error::Closed(code, message)) => self.close(code, message),
        }
    }

    fn apply(&mut self, operation: Operation) -> Result<(Vec<Vec<u8>>, Transfer), Error> {
        if let Operation::Abort(abort) = operation {
            return Err(match abort.reason() {
                Reason::Cancelled => {
                    Error::Closed(closed::Code::Cancelled, "the host cancelled the session")
                }
                _ => Error::Closed(closed::Code::HostFailed, "the host failed"),
            });
        }
        let transfer = match &mut self.state {
            State::Idle => match operation {
                Operation::Frame(raw) => self.assign(&raw)?,
                _ => return Err(unexpected("the session waits for an assignment")),
            },
            State::Job(job) => {
                let Job { pin, invocation } = &mut **job;
                match operation {
                    Operation::Frame(raw) if invocation.is_waiting() => {
                        let reply = decode(&raw)?;
                        if reply.id != pin.id || reply.assignment != pin.assignment {
                            return Err(protocol_error("the reply is for another assignment"));
                        }
                        invocation.receive(reply.message)?
                    }
                    Operation::Read(read) => invocation.read(read)?,
                    Operation::Call(call) => invocation.call(&self.app, call)?,
                    Operation::Complete(complete) => invocation.complete(complete)?,
                    Operation::Unwound(unwound) => invocation.unwound(unwound.token)?,
                    _ => return Err(unexpected("a callback has control")),
                }
            }
            State::Closed(_) => return Err(unexpected("the session is closed")),
        };
        Ok((self.send(&transfer)?, transfer))
    }

    /// Open the job of an assignment. Once the job is open, an error can reach the runtime.
    fn assign(&mut self, raw: &[u8]) -> Result<Transfer, Error> {
        let frame = decode(raw)?;
        let invoke = match frame.message {
            Some(Message::Invoke(invoke)) => Some(invoke),
            Some(Message::Act(_) | Message::Observe(_) | Message::Inquire(_)) => None,
            _ => return Err(protocol_error("the frame is not an assignment")),
        };
        if !frame
            .assignment
            .as_ref()
            .is_some_and(|assignment| assignment.slot > 0 && assignment.epoch > 0)
        {
            return Err(protocol_error("the assignment has no valid ID"));
        }
        let pin = Frame {
            id: frame.id,
            assignment: frame.assignment,
            message: None,
        };
        let mut invocation = Invocation::new(self.last_token);
        let started = match invoke {
            Some(invoke) => invocation.start(&self.app, invoke),
            None => Err(Error::Closed(
                closed::Code::UnsupportedJob,
                "provider requests are not supported",
            )),
        };
        self.state = State::Job(Box::new(Job { pin, invocation }));
        started
    }

    /// Take the frames that go before the transfer. `Idle` ends the job.
    fn send(&mut self, transfer: &Transfer) -> Result<Vec<Vec<u8>>, Error> {
        let State::Job(job) = &mut self.state else {
            return Ok(Vec::new());
        };
        let mut frames = Vec::new();
        for batch in job.invocation.batches.take() {
            frames.push(job.frame(Message::Batch(batch))?);
        }
        if matches!(transfer, Transfer::Idle(_)) {
            let count = job.invocation.batches.count;
            frames.push(job.frame(Message::Finish(Finish { count }))?);
            self.last_token = job.invocation.last_token;
            self.state = State::Idle;
        }
        Ok(frames)
    }

    /// End the session and drop what is staged. The runtime hears of a failure in an open job.
    fn close(&mut self, code: closed::Code, message: &'static str) -> Vec<u8> {
        let closed = closed(code, message);
        let before = mem::replace(&mut self.state, State::Closed(closed.clone()));
        let mut frames = Vec::new();
        if let State::Job(job) = before
            && code != closed::Code::Cancelled
        {
            frames.extend(job.frame(Message::Failure(message.to_owned())));
        }
        output(frames, Transfer::Closed(closed))
    }
}

fn encode(frame: &Frame) -> Result<Vec<u8>, Error> {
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
        Operation::Frame(_) | Operation::Abort(_) => 0,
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
