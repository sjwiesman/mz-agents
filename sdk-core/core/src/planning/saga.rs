//! Decide whether a saga goes on, goes back or waits. The host reports the outcome of each action.
//!
//! ```text
//! {"start": {}}                                                            proceed
//! {"committed": {"action": "charge", "handle": 2,
//!                "answer": {"result": "1", "acquired": true}}}             proceed
//! {"committed": {"action": "send", "handle": 4,
//!                "answer": {"refusal": "closed"}}}                         reverse charge, handle 2
//! {"reversed": {"answer": {"result": "null"}}}                             compensated
//! ```
//!
//! Handles are the numbers that the invocation gave out. Once the saga does not proceed, its body
//! cannot commit anything more, and what the body returns does not count. A pause means that neither
//! the next step nor an inverse is safe until somebody settles the outcome.
//!
//! The opaque state is `{"earned", "failure", "next"}`. `earned` lists what this saga obtained itself,
//! the latest last. `failure` is the refusal that started the reversal, or null.
use super::{command, known, text};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use serde_json::{Value, json};

pub(super) fn step(state: Value, event: Value) -> Result<(Value, Value), String> {
    let (name, body) = command(event)?;
    match name.as_str() {
        "start" if state.is_null() => {
            known(&body, &[])?;
            Ok(planned(Vec::new(), Value::Null, json!({"proceed": {}})))
        }
        "start" => Err("the saga has already started".into()),
        "committed" | "reversed" | "next" if state.is_null() => {
            Err("the saga has not started".into())
        }
        "committed" => committed(state, &body),
        "reversed" => reversed(state, &body),
        "next" => {
            known(&body, &[])?;
            let next = state.get("next").ok_or("invalid planner state")?.clone();
            Ok((state, next))
        }
        _ => Err(format!("unknown saga event: {name}")),
    }
}

/// Take the outcome of a commit that the body asked for.
fn committed(state: Value, body: &Value) -> Result<(Value, Value), String> {
    if state["next"].get("proceed").is_none() {
        return Err("the saga has stopped".into());
    }
    let mut earned = earned(&state)?;
    known(body, &["action", "handle", "answer"])?;
    let (action, handle) = (text(body, "action")?, integer(body, "handle")?);
    match answer(&body["answer"])? {
        Some(Answer::Result { acquired }) => {
            // Another workflow owns a commit that this one did not acquire.
            if acquired {
                earned.push(json!({"action": action, "handle": handle}));
            }
            Ok(planned(earned, Value::Null, json!({"proceed": {}})))
        }
        Some(Answer::Refusal(reason)) => {
            let failure = json!({"failed_action": action, "reason": reason});
            Ok(back(earned, failure))
        }
        Some(Answer::Unknown(reason)) => Ok(pause(earned, Value::Null, reason)),
        None => Err("the commit has no outcome yet".into()),
    }
}

/// Take the outcome of the compensation in `next`.
fn reversed(state: Value, body: &Value) -> Result<(Value, Value), String> {
    let Some(reversing) = state["next"].get("reverse") else {
        return Err("nothing is being reversed".into());
    };
    let (earned, failure) = (earned(&state)?, state["failure"].clone());
    known(body, &["answer"])?;
    match answer(&body["answer"])? {
        Some(Answer::Result { .. }) => Ok(back(earned, failure)),
        Some(Answer::Refusal(reason)) => {
            let next = json!({"blocked": {
                "failed_action": text(&failure, "failed_action")?,
                "compensation": text(reversing, "action")?,
                "reason": reason,
            }});
            Ok(planned(earned, failure, next))
        }
        Some(Answer::Unknown(reason)) => Ok(pause(earned, failure, reason)),
        None => Err("the compensation has no outcome yet".into()),
    }
}

/// Reverse the latest commit that is left. Without one, the refusal is the result.
fn back(mut earned: Vec<Value>, failure: Value) -> (Value, Value) {
    let next = match earned.pop() {
        Some(commit) => json!({"reverse": commit}),
        None => json!({"compensated": failure}),
    };
    planned(earned, failure, next)
}

fn pause(earned: Vec<Value>, failure: Value, reason: &str) -> (Value, Value) {
    planned(earned, failure, json!({"pause": {"reason": reason}}))
}

fn planned(earned: Vec<Value>, failure: Value, next: Value) -> (Value, Value) {
    let state = json!({"earned": earned, "failure": failure, "next": next});
    (state, next)
}

fn earned(state: &Value) -> Result<Vec<Value>, String> {
    let earned = state["earned"].as_array().cloned();
    earned.ok_or_else(|| "invalid saga state".into())
}

enum Answer<'a> {
    Result { acquired: bool },
    Refusal(&'a str),
    Unknown(&'a str),
}

/// An answer without a terminal is an outcome that is still missing. Null counts as absent.
fn answer(value: &Value) -> Result<Option<Answer<'_>>, String> {
    known(value, &["result", "refusal", "unknown", "acquired"])?;
    let acquired = match value.get("acquired") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(acquired)) => *acquired,
        Some(_) => return Err("a saga needs a boolean: acquired".into()),
    };
    let present = |name: &str| value.get(name).is_some_and(|found| !found.is_null());
    match (present("result"), present("refusal"), present("unknown")) {
        (false, false, false) => Ok(None),
        (true, false, false) => text(value, "result").map(|_| Some(Answer::Result { acquired })),
        (false, true, false) => text(value, "refusal").map(|why| Some(Answer::Refusal(why))),
        (false, false, true) => text(value, "unknown").map(|why| Some(Answer::Unknown(why))),
        _ => Err("an answer has one outcome".into()),
    }
}

fn integer(value: &Value, name: &str) -> Result<i64, String> {
    let found = value.get(name).and_then(Value::as_i64);
    found.ok_or_else(|| format!("a saga needs an integer: {name}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(state: Value, action: &str, handle: i64, answer: Value) -> (Value, Value) {
        let body = json!({"action": action, "handle": handle, "answer": answer});
        step(state, json!({"committed": body})).unwrap()
    }

    fn started() -> Value {
        step(Value::Null, json!({"start": {}})).unwrap().0
    }

    #[test]
    fn only_acquired_commits_are_reversed() {
        let (state, _) = commit(
            started(),
            "charge",
            2,
            json!({"result": "1", "acquired": true}),
        );
        let (state, _) = commit(state, "book", 3, json!({"result": "2"}));
        let (state, next) = commit(state, "send", 4, json!({"refusal": ""}));
        assert_eq!(next, json!({"reverse": {"action": "charge", "handle": 2}}));
        let event = json!({"reversed": {"answer": {"result": "null"}}});
        let (state, next) = step(state, event.clone()).unwrap();
        let compensated = json!({"compensated": {"failed_action": "send", "reason": ""}});
        assert_eq!(next, compensated);
        assert_eq!(step(state, event).unwrap_err(), "nothing is being reversed");
    }

    #[test]
    fn a_refusal_with_nothing_to_reverse_is_the_result() {
        let (_, next) = commit(started(), "send", 1, json!({"refusal": "closed"}));
        let compensated = json!({"compensated": {"failed_action": "send", "reason": "closed"}});
        assert_eq!(next, compensated);
    }

    #[test]
    fn a_saga_starts_once() {
        let error = step(Value::Null, json!({"next": {}})).unwrap_err();
        assert_eq!(error, "the saga has not started");
        let error = step(started(), json!({"start": {}})).unwrap_err();
        assert_eq!(error, "the saga has already started");
    }

    #[test]
    fn bad_input_is_an_error() {
        for event in [
            json!(null),
            json!({}),
            json!({"next": {}, "start": {}}),
            json!({"other": {}}),
            json!({"committed": null}),
            json!({"committed": {"action": "a", "handle": 1}}),
            json!({"committed": {"action": "a", "handle": "1", "answer": {"result": "1"}}}),
            json!({"committed": {"action": "a", "handle": 1, "answer": {"result": 1}}}),
            json!({"committed": {"action": "a", "handle": 1, "answer": {"done": "1"}}}),
            json!({"committed": {"action": "a", "handle": 1, "answer": {
                "result": "1", "refusal": "no",
            }}}),
        ] {
            assert!(step(started(), event.clone()).is_err(), "{event}");
        }
        let event = json!({"reversed": {"answer": {"refusal": "no"}}});
        for state in [json!(1), json!([]), json!({"next": {"reverse": {}}})] {
            assert!(step(state.clone(), event.clone()).is_err(), "{state}");
        }
    }
}
