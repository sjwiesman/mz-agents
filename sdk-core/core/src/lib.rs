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
mod generated;
mod invocation;
mod link;
mod planning;
mod provider;
mod registration;
mod rules;
mod session;
mod validation;
mod values;

#[allow(dead_code, clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_includes.rs"));
}

pub use generated::expand;
pub use link::Link;
pub use planning::plan;
pub use registration::build;
pub use session::Session;
pub use values::value;

use alloc::{string::String, vec::Vec};
use prost::Message;
use proto::mz_workflows::host::{RuleRequest, RuleResult, closed, rejected, rule_result};

/// Decoding drops unknown fields, which could change what a message means.
fn decode_message<M: Message + Default>(what: &str, raw: &[u8]) -> Result<M, String> {
    let message = M::decode(raw).map_err(|_| alloc::format!("invalid {what}"))?;
    if message.encode_to_vec() != raw {
        return Err(alloc::format!(
            "{what}: unknown fields or a noncanonical encoding"
        ));
    }
    Ok(message)
}

/// Check policy output against an installed application. No session or provider is needed.
pub fn rules(input: &[u8]) -> Vec<u8> {
    use rule_result::Result::{Error, Rules};
    let result = match RuleRequest::decode(input) {
        Ok(request) if request.encode_to_vec() == input => {
            match rules::normalize_rules(&request.artifact, &request.rules) {
                Ok(bytes) => Rules(bytes),
                Err(error) => Error(error),
            }
        }
        _ => Error("invalid rule request".into()),
    };
    RuleResult {
        result: Some(result),
    }
    .encode_to_vec()
}

/// Why an input has no ordinary transfer. Only the message of `Declined` contains application values.
#[derive(Debug)]
enum Error {
    /// The input changes nothing. Return this only before the first change to the session.
    Rejected(rejected::Code, &'static str),
    /// Like `Rejected`, for a request that the run of an agent cannot make. The model reads why.
    Declined(String),
    /// The session is over.
    Closed(closed::Code, &'static str),
}

fn protocol_error(message: &'static str) -> Error {
    Error::Closed(closed::Code::ProtocolError, message)
}

fn unexpected(message: &'static str) -> Error {
    Error::Rejected(rejected::Code::UnexpectedInput, message)
}

/// The operation is known, and its contents do not fit the application or the callback.
fn invalid(message: &'static str) -> Error {
    Error::Rejected(rejected::Code::InvalidInput, message)
}

fn not_granted(message: &'static str) -> Error {
    Error::Rejected(rejected::Code::NotGranted, message)
}

fn inactive() -> Error {
    let message = "the callback is not in control";
    Error::Rejected(rejected::Code::InactiveToken, message)
}
