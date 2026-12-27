//! The connection that the workers of one process share.
//!
//! Each worker has a session of its own, which knows nothing of the others. The link gives the frames of all
//! of them to one socket and sorts what comes back.
//!
//! ```text
//! worker 1  [ frame of 150 KiB ]        ┐  data 1 (64 KiB, more)
//! worker 2  [ frame of 1 KiB ]          ┴▶ data 2 (1 KiB)
//!                                          data 1 (64 KiB, more)
//!                                          data 1 (22 KiB)
//! ```
//!
//! Three rules keep one worker from holding up another.
//!
//! - Frames go out in pieces, and the workers that have something to send take turns.
//! - A worker begins a frame only while it has credit. The runtime gives the credit back once it has consumed a
//!   frame. It consumes only whole frames, so a frame that has begun goes on even if it costs more than is left.
//! - Nothing waits here. Whoever reads the socket can always hand over what it read.
//!
//! packet.proto has the packets. The runtime has the other end in packets.py.

use alloc::{
    collections::{BTreeMap, VecDeque},
    string::String,
    vec::Vec,
};

use core::ops::Bound::{Excluded, Unbounded};

use prost::Message as _;

use crate::proto::mz_workflows::host::{
    Carried, LinkInput, LinkOutput, Message, Over, Quiet, link_input::Input, link_output::Output,
};
use crate::proto::mz_workflows_contracts::protocol::{Data, Ended, Packet, packet::Kind};
use crate::session::MAX_FRAME;

/// The largest piece of a frame.
const PIECE: usize = 64 << 10;
/// What a worker may have on its way when it begins a frame.
const WINDOW: i64 = 1 << 20;
/// A piece costs its size and this much, so that many small ones are not free.
const OVERHEAD: usize = 64;
/// The most workers of one process that are not over.
const MAX_WORKERS: usize = 1024;

/// One end of a connection. Dropping it is all that closing it takes.
pub struct Link {
    /// Every worker that the runtime has not ended.
    workers: BTreeMap<u32, Worker>,
    /// The number of the newest worker. A lower one is in `workers`, or it is over.
    last: u32,
    /// The worker that sent the last piece.
    turn: u32,
    broken: Option<String>,
}

struct Worker {
    /// What the host has handed over, in its order.
    out: VecDeque<Out>,
    /// How much of the first frame has left.
    sent: usize,
    /// It is negative after a frame that cost more than was left.
    credit: i64,
    /// The pieces of a frame that is not complete.
    incoming: Vec<u8>,
    /// Whether the host still wants frames for this worker.
    listening: bool,
}

enum Out {
    Hello(Vec<u8>),
    Frame(Vec<u8>),
    End,
}

impl Worker {
    fn ready(&self) -> bool {
        match self.out.front() {
            Some(Out::Frame(_)) => self.sent > 0 || self.credit > 0,
            other => other.is_some(),
        }
    }

    /// The next packet, and whether it completes a frame. The worker has to be ready.
    fn next(&mut self) -> (Kind, bool) {
        if let Some(Out::Frame(frame)) = self.out.front() {
            let end = frame.len().min(self.sent + PIECE);
            let piece = frame[self.sent..end].to_vec();
            let more = end < frame.len();
            self.credit -= (piece.len() + OVERHEAD) as i64;
            self.sent = if more { end } else { 0 };
            if !more {
                self.out.pop_front();
            }
            return (Kind::Data(Data { piece, more }), !more);
        }
        match self.out.pop_front() {
            Some(Out::Hello(hello)) => (Kind::Open(hello), false),
            _ => (Kind::End(Ended::default()), false),
        }
    }
}

impl Default for Link {
    fn default() -> Self {
        Self::new()
    }
}

impl Link {
    pub fn new() -> Self {
        Self {
            workers: BTreeMap::new(),
            last: 0,
            turn: 0,
            broken: None,
        }
    }

    /// Take one serialized `LinkInput` and return the serialized `LinkOutput`.
    pub fn step(&mut self, input: &[u8]) -> Vec<u8> {
        let output = match self.apply(input) {
            Ok(output) => output,
            Err(why) => Output::Broken(self.broken.insert(why.into()).clone()),
        };
        LinkOutput {
            output: Some(output),
        }
        .encode_to_vec()
    }

    fn apply(&mut self, input: &[u8]) -> Result<Output, &'static str> {
        if let Some(why) = &self.broken {
            return Ok(Output::Broken(why.clone()));
        }
        let input = LinkInput::decode(input).ok().and_then(|input| input.input);
        match input.ok_or("the input of the link is not known")? {
            Input::Open(hello) => self.open(hello),
            Input::Send(Carried { worker, frame }) => {
                if frame.len() > MAX_FRAME {
                    return Ok(Output::Failed(worker));
                }
                self.queue(worker, Out::Frame(frame))
            }
            Input::End(worker) => self.end(worker),
            Input::Received(message) => self.receive(&message),
            Input::Next(_) => Ok(self.next()),
        }
    }

    fn open(&mut self, hello: Vec<u8>) -> Result<Output, &'static str> {
        if self.workers.len() == MAX_WORKERS {
            return Err("a process has too many workers");
        }
        if hello.len() > PIECE {
            return Err("the hello is too long");
        }
        // A process would need years to use them all.
        self.last = self.last.checked_add(1).ok_or("no number is left")?;
        let worker = Worker {
            out: VecDeque::from([Out::Hello(hello)]),
            sent: 0,
            credit: WINDOW,
            incoming: Vec::new(),
            listening: true,
        };
        self.workers.insert(self.last, worker);
        Ok(Output::Opened(self.last))
    }

    /// The host can hear a little later than the link that a worker is over. What it says until then is lost,
    /// as on a socket that is closing.
    fn queue(&mut self, number: u32, out: Out) -> Result<Output, &'static str> {
        if number == 0 || number > self.last {
            return Err("the host named a worker that it never opened");
        }
        if let Some(worker) = self.workers.get_mut(&number)
            && worker.listening
        {
            worker.out.push_back(out);
        }
        Ok(Output::Quiet(Quiet {}))
    }

    fn end(&mut self, number: u32) -> Result<Output, &'static str> {
        let output = self.queue(number, Out::End)?;
        if let Some(worker) = self.workers.get_mut(&number) {
            worker.listening = false;
            worker.incoming = Vec::new();
        }
        Ok(output)
    }

    /// The next message, from the worker after the one that sent last.
    fn next(&mut self) -> Output {
        let ready = |(&number, worker): (&u32, &Worker)| worker.ready().then_some(number);
        let after = self
            .workers
            .range((Excluded(self.turn), Unbounded))
            .find_map(ready);
        let Some(number) = after.or_else(|| self.workers.iter().find_map(ready)) else {
            return Output::Quiet(Quiet {});
        };
        self.turn = number;
        let worker = self.workers.get_mut(&number).expect("it is ready");
        let (kind, complete) = worker.next();
        let packet = Packet {
            worker: number,
            kind: Some(kind),
        };
        Output::Message(Message {
            data: packet.encode_to_vec(),
            sent: if complete { number } else { 0 },
        })
    }

    fn receive(&mut self, message: &[u8]) -> Result<Output, &'static str> {
        let Ok(Packet {
            worker: number,
            kind: Some(kind),
        }) = Packet::decode(message)
        else {
            return Err("the runtime sent a packet that nobody can read");
        };
        // The runtime ends each worker once, and says nothing more about it.
        let worker = self
            .workers
            .get_mut(&number)
            .ok_or("the runtime sent a packet for a worker that is not open")?;
        match kind {
            Kind::Credit(credit) => worker.credit += i64::from(credit),
            Kind::Data(Data { piece, more }) if worker.listening => {
                worker.incoming.extend_from_slice(&piece);
                if worker.incoming.len() > MAX_FRAME {
                    worker.incoming = Vec::new();
                    worker.listening = false;
                    // The host ends the worker, which needs its place in the queue.
                    worker.out.push_back(Out::End);
                    return Ok(Output::Failed(number));
                }
                if !more {
                    let frame = core::mem::take(&mut worker.incoming);
                    return Ok(Output::Frame(Carried {
                        worker: number,
                        frame,
                    }));
                }
            }
            Kind::Data(_) => {}
            Kind::End(Ended { cause, reason }) => {
                self.workers.remove(&number);
                return Ok(Output::Over(Over {
                    worker: number,
                    cause,
                    reason,
                }));
            }
            Kind::Open(_) => return Err("the runtime opened a worker"),
        }
        Ok(Output::Quiet(Quiet {}))
    }
}
