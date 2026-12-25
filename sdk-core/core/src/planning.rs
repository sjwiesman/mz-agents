//! Portable state transitions. A host can persist a snapshot or pass it to another binding.
//! The snapshot is data, never a native handle. The host runs callbacks between transitions.
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use serde_json::{Value, json};

use crate::values;

mod agent;
mod loops;
mod model;
mod saga;

/// Execute one event as described in the planning contract.
pub fn plan(input: &[u8]) -> Vec<u8> {
    match transition(input) {
        Ok(output) => output.into_bytes(),
        Err(error) => json!({"error":error}).to_string().into_bytes(),
    }
}

fn transition(input: &[u8]) -> Result<String, String> {
    let text = core::str::from_utf8(input).map_err(|_| "expected UTF-8")?;
    let mut request = values::parse(text)?;
    known(&request, &["machine", "state", "event"])?;
    let obj = request
        .as_object_mut()
        .ok_or("expected a planning request")?;
    let state = obj.remove("state").ok_or("missing state")?;
    let event = obj.remove("event").ok_or("missing event")?;
    if !event
        .as_object()
        .is_some_and(|fields| fields.len() == 1 && fields.values().all(Value::is_object))
    {
        return Err("expected exactly one event".into());
    }
    let step = match obj.get("machine").and_then(Value::as_str) {
        Some("loop") => loops::step,
        Some("saga") => saga::step,
        Some("agent") => agent::step,
        Some("model") => model::step,
        _ => return Err("unknown planning machine".into()),
    };
    let (state, next) = step(state, event)?;
    values::render(&json!({"state":state, "next":next}))
}

/// An event has one key, which names it.
fn command(event: Value) -> Result<(String, Value), String> {
    if let Value::Object(map) = event {
        let mut entries = map.into_iter();
        if let (Some(entry), None) = (entries.next(), entries.next()) {
            return Ok(entry);
        }
    }
    Err("a planning operation event is an object with one key".into())
}

fn known(value: &Value, names: &[&str]) -> Result<(), String> {
    let map = value
        .as_object()
        .ok_or("a planning operation event needs an object")?;
    match map.keys().find(|key| !names.contains(&key.as_str())) {
        Some(key) => Err(format!(
            "unknown field in a planning operation event: {key}"
        )),
        None => Ok(()),
    }
}

fn text<'a>(value: &'a Value, name: &str) -> Result<&'a str, String> {
    let found = value.get(name).and_then(Value::as_str);
    found.ok_or_else(|| format!("a planning operation needs text: {name}"))
}
