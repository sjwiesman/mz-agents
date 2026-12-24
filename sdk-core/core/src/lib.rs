//! The worker session that every SDK embeds.
//!
//! A [`Session`] takes serialized `Input` messages and answers each with a serialized `Output`. The
//! schema is `sdk-core/proto/host.proto`, and the README next to it says how a host drives a session.
//! The core does no I/O and never calls the host, so nothing in it is active while user code runs.
#![forbid(unsafe_code)]
#![no_std]

extern crate alloc;

mod application;
mod batch;
mod invocation;
mod session;

#[allow(dead_code, clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_includes.rs"));
}

pub use session::Session;

use proto::mz_workflows::host::{closed, rejected};

/// Why an input has no ordinary transfer. The messages contain no application values.
#[derive(Debug)]
enum Error {
    /// The input changes nothing. Return this only before the first change to the session.
    Rejected(rejected::Code, &'static str),
    /// The session is over.
    Closed(closed::Code, &'static str),
}

fn protocol_error(message: &'static str) -> Error {
    Error::Closed(closed::Code::ProtocolError, message)
}
