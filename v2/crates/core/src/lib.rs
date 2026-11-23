//! Deterministic, I/O-free execution semantics shared by the v2 SDK adapters.
pub mod identity;
mod invocation;
pub mod keys;
mod operations;
pub mod protocol;
mod replay;
pub mod value;
pub mod verify;

pub use invocation::Invocation;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, thiserror::Error)]
#[error("{kind}: {message}")]
pub struct Error {
    #[serde(rename = "type")]
    pub kind: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}
impl Error {
    pub fn new(kind: &str, message: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            message: message.into(),
            data: None,
        }
    }
    pub fn json(&self) -> String {
        serde_json::to_string(self).expect("error JSON")
    }
    pub fn usage(message: impl Into<String>) -> Self {
        Self::new("UsageError", message)
    }
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Ready { value: Value },
    Needs { keys: Vec<String> },
    Waiting { keys: Vec<String> },
    Failed { error: Error },
    Execute { token: u64 },
    Next { index: usize },
}
impl Outcome {
    pub fn ready(value: Value) -> Self {
        Self::Ready { value }
    }
}
impl From<Error> for Outcome {
    fn from(error: Error) -> Self {
        Self::Failed { error }
    }
}

pub(crate) fn text<'a>(v: &'a Value, field: &str) -> Result<&'a str> {
    v.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::usage(format!("{field} must be a string")))
}
pub(crate) fn strings(v: &Value) -> Result<Vec<String>> {
    v.as_array()
        .ok_or_else(|| Error::usage("expected an array"))?
        .iter()
        .map(|s| {
            s.as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::usage("expected string"))
        })
        .collect()
}
pub(crate) fn unique(keys: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out = Vec::new();
    for key in keys {
        if !out.contains(&key) {
            out.push(key);
        }
    }
    out
}
