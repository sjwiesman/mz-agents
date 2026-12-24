//! Plan which calls make up a loop. The host makes each call and passes back where it ended.
//!
//! ```text
//! {"start": {"state": "0", "inputs": "8"}}                              step at 0
//! {"resume": {"reached": {"stopped": false, "position": 1, "state": "3"}}}  step at 1
//! {"resume": {"reached": {"stopped": false, "position": 2, "state": "5"}}}  range from 2, width 2
//! {"resume": {"reached": {"stopped": true, "position": 3, "state": "9"}}}   reached, stopped at 3
//! ```
//!
//! Each part of a whole loop is as wide as everything before it, so the caller of a long loop makes
//! few calls. A range is a walk over its two halves. State and inputs are text that only the steps
//! read. `after` needs no walk: it says what a step at a position returns.
//!
//! The opaque state is `{"half", "end", "next"}`. Both numbers are null for a whole loop.
use super::{command, known, text};
use alloc::format;
use alloc::string::String;

use serde_json::{Value, json};

pub(super) fn step(state: Value, event: Value) -> Result<(Value, Value), String> {
    let (name, body) = command(event)?;
    match name.as_str() {
        "after" => {
            known(&body, &["position", "stopped", "state"])?;
            let position = add(integer(&body, "position")?, 1)?;
            let next = reached(flag(&body, "stopped")?, position, text(&body, "state")?);
            Ok((state, next))
        }
        "start" if state.is_null() => start(&body),
        "start" => Err("the loop has already started".into()),
        "resume" | "next" if state.is_null() => Err("the loop has not started".into()),
        "resume" => resume(&state, &body),
        "next" => {
            known(&body, &[])?;
            let next = state.get("next").ok_or("invalid planner state")?.clone();
            Ok((state, next))
        }
        _ => Err(format!("unknown loop event: {name}")),
    }
}

/// Walk a whole loop, or one range if there is a width.
fn start(body: &Value) -> Result<(Value, Value), String> {
    known(body, &["state", "inputs", "first", "width"])?;
    let first = optional(body, "first")?.unwrap_or(0);
    let width = optional(body, "width")?;
    if width.is_some_and(|width| width < 2 || width & (width - 1) != 0) {
        return Err("the width of a range is a power of two above one".into());
    }
    let half = width.map(|width| width / 2);
    let end = width.map(|width| add(first, width)).transpose()?;
    let next = part(half, first, text(body, "state")?, text(body, "inputs")?);
    Ok(planned(half, end, next))
}

/// Go on from where the part in `next` ended.
fn resume(state: &Value, body: &Value) -> Result<(Value, Value), String> {
    let next = &state["next"];
    let (part_of, first, width) = if let Some(step) = next.get("step") {
        (step, integer(step, "position")?, 1)
    } else if let Some(range) = next.get("range") {
        (range, integer(range, "first")?, integer(range, "width")?)
    } else {
        return Err("the loop has ended".into());
    };
    known(body, &["reached"])?;
    let found = &body["reached"];
    known(found, &["stopped", "position", "state"])?;
    let stopped = flag(found, "stopped")?;
    let position = integer(found, "position")?;
    let reached_state = text(found, "state")?;

    let part_end = add(first, width)?;
    if position <= first || position > part_end || !(stopped || position == part_end) {
        return Err("a part of a loop ended at the wrong position".into());
    }
    let (half, end) = (optional(state, "half")?, optional(state, "end")?);
    let next = if stopped || end == Some(position) {
        reached(stopped, position, reached_state)
    } else {
        part(half, position, reached_state, text(part_of, "inputs")?)
    };
    Ok(planned(half, end, next))
}

fn planned(half: Option<i64>, end: Option<i64>, next: Value) -> (Value, Value) {
    (json!({"half": half, "end": end, "next": next}), next)
}

fn part(half: Option<i64>, first: i64, state: &str, inputs: &str) -> Value {
    match half.unwrap_or(first.max(1)) {
        1 => json!({"step": {"position": first, "state": state, "inputs": inputs}}),
        width => {
            json!({"range": {"first": first, "width": width, "state": state, "inputs": inputs}})
        }
    }
}

fn reached(stopped: bool, position: i64, state: &str) -> Value {
    json!({"reached": {"stopped": stopped, "position": position, "state": state}})
}

fn add(position: i64, width: i64) -> Result<i64, String> {
    position
        .checked_add(width)
        .ok_or_else(|| "a loop position has at most 64 bits".into())
}

fn flag(value: &Value, name: &str) -> Result<bool, String> {
    let found = value.get(name).and_then(Value::as_bool);
    found.ok_or_else(|| format!("a loop needs a boolean: {name}"))
}

fn integer(value: &Value, name: &str) -> Result<i64, String> {
    let found = value.get(name).and_then(Value::as_i64);
    found
        .filter(|number| *number >= 0)
        .ok_or_else(|| format!("a loop needs a nonnegative integer: {name}"))
}

fn optional(value: &Value, name: &str) -> Result<Option<i64>, String> {
    match value.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => integer(value, name).map(Some),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(stopped: bool, position: i64) -> Value {
        json!({"resume": reached(stopped, position, "s")})
    }

    /// Run a loop to its end by walking every range, and count the steps.
    fn run(start: Value, length: i64, steps: &mut i64) -> Value {
        let (mut state, mut next) = step(Value::Null, json!({"start": start})).unwrap();
        loop {
            let found = if let Some(one) = next.get("step") {
                assert_eq!(one["position"], *steps);
                *steps += 1;
                let after = json!({
                    "position": one["position"], "stopped": *steps == length, "state": "s",
                });
                step(Value::Null, json!({"after": after})).unwrap().1
            } else if let Some(range) = next.get("range") {
                run(range.clone(), length, steps)
            } else {
                return next;
            };
            (state, next) = step(state, json!({"resume": found})).unwrap();
        }
    }

    #[test]
    fn a_loop_runs_every_step_once_in_order() {
        for length in 1..40 {
            let mut steps = 0;
            let end = run(json!({"state": "s", "inputs": "in"}), length, &mut steps);
            assert_eq!((steps, end), (length, reached(true, length, "s")));
        }
    }

    #[test]
    fn after_is_the_next_position() {
        let event = json!({"after": {"position": 4, "stopped": false, "state": "s"}});
        assert_eq!(
            step(Value::Null, event),
            Ok((Value::Null, reached(false, 5, "s")))
        );
    }

    #[test]
    fn a_loop_starts_once_and_ends_once() {
        let start = json!({"start": {"state": "s", "inputs": "in"}});
        let error = step(Value::Null, at(false, 1)).unwrap_err();
        assert_eq!(error, "the loop has not started");
        let (state, _) = step(Value::Null, start.clone()).unwrap();
        let error = step(state.clone(), start).unwrap_err();
        assert_eq!(error, "the loop has already started");
        let (state, _) = step(state, at(true, 1)).unwrap();
        assert_eq!(step(state, at(true, 2)).unwrap_err(), "the loop has ended");
    }

    #[test]
    fn bad_input_is_an_error() {
        let max = i64::MAX;
        for event in [
            json!(null),
            json!({}),
            json!({"start": {}, "next": {}}),
            json!({"other": {}}),
            json!({"start": null}),
            json!({"start": {"state": 1, "inputs": "in"}}),
            json!({"start": {"state": "s", "inputs": "in", "extra": 1}}),
            json!({"start": {"state": "s", "inputs": "in", "first": -1}}),
            json!({"start": {"state": "s", "inputs": "in", "width": 0}}),
            json!({"start": {"state": "s", "inputs": "in", "first": max, "width": 2}}),
            json!({"after": {"position": max, "stopped": false, "state": "s"}}),
        ] {
            assert!(step(Value::Null, event.clone()).is_err(), "{event}");
        }
        for state in [
            json!(1),
            json!([]),
            json!({"next": {"step": {}}}),
            json!({"next": {"range": {"first": max, "width": max}}}),
        ] {
            assert!(step(state.clone(), at(false, 1)).is_err(), "{state}");
        }
    }
}
