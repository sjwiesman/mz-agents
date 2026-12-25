//! Run an agent as a state machine that a host drives with plain JSON.
//!
//! A turn of the model and each of its tool calls take one step apiece. A changed result then repeats
//! its own call and the turns after it, and leaves everything before it alone.
//!
//! ```text
//! start {limits, state}      null
//! next {tools}               prepare, because the model has to be asked
//! request {task}             ask {request}, to send to the model
//! replied {reply}            stepped {stop: false}, because the reply has calls
//! next {tools}               use {call}, to run a tool
//! used {left, content}       stepped {stop: false}
//! next {tools}               prepare
//! request {task}             ask {request} with the result in its history
//! replied {reply}            check {output}, because only the host knows the output model
//! accepted {output}          stepped {stop: true}
//! ```
//!
//! `unanswered`, `rejected` and `propose` cover a silent model, a wrong answer and a proposal. `state`
//! returns what the next step of the run starts from. An error leaves the caller with its old state.
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use serde::de::{DeserializeOwned, Error};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::values;

const PROPOSED: &str = "Proposed. Not carried out.";
const UNKNOWN: &str = "Nobody knows yet whether this happened. Do not repeat it or do something else in its place. \
     Say in your answer that somebody has to check it.";

type Object = serde_json::Map<String, Value>;

/// Take one event. Returns the new opaque state and what the host does next.
pub(super) fn step(state: Value, event: Value) -> Result<(Value, Value), String> {
    let event = Event::deserialize(event).map_err(|e| format!("invalid agent event: {e}"))?;
    if let Event::Start(options) = event {
        if !state.is_null() {
            return Err("a run that has a state cannot start".into());
        }
        return Ok((json!(Run::start(options)?), Value::Null));
    }
    if state.is_null() {
        return Err("a run begins with start".into());
    }
    let mut run = Run::read(state)?;
    let next = run.take(event)?;
    Ok((json!(run), next))
}

/// Reads a record from an object only. A derived reader also takes a list of the fields in order.
struct Record<T>(T);

impl<'de, T: DeserializeOwned> Deserialize<'de> for Record<T> {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        let fields = Value::Object(Object::deserialize(from)?);
        T::deserialize(fields).map(Self).map_err(D::Error::custom)
    }
}

fn record<'de, D: Deserializer<'de>, T: DeserializeOwned>(from: D) -> Result<T, D::Error> {
    Record::deserialize(from).map(|Record(item)| item)
}

fn records<'de, D: Deserializer<'de>, T: DeserializeOwned>(from: D) -> Result<Vec<T>, D::Error> {
    let items = Vec::<Record<T>>::deserialize(from)?;
    Ok(items.into_iter().map(|Record(item)| item).collect())
}

fn entries<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    from: D,
) -> Result<BTreeMap<String, T>, D::Error> {
    let items = BTreeMap::<String, Record<T>>::deserialize(from)?;
    Ok(items.into_iter().map(|(key, item)| (key, item.0)).collect())
}

/// A derived enum also reads `{"limit": null}`, so this takes the text first.
fn stopped<'de, D: Deserializer<'de>>(from: D) -> Result<Option<Stopped>, D::Error> {
    let name = Option::<String>::deserialize(from)?;
    name.map(|name| Stopped::deserialize(Value::String(name)))
        .transpose()
        .map_err(D::Error::custom)
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Event {
    /// `limits` and `state`, which are both optional, or the limits themselves.
    Start(Object),
    Next {
        tools: Vec<String>,
    },
    Request {
        #[serde(deserialize_with = "record")]
        task: Task,
    },
    Replied {
        #[serde(deserialize_with = "record")]
        reply: Reply,
    },
    Unanswered {
        reason: String,
    },
    Accepted {
        output: Value,
    },
    Rejected {
        reason: String,
    },
    Propose {
        action: String,
        #[serde(deserialize_with = "record")]
        by: Identity,
        payload: String,
    },
    Used(#[serde(deserialize_with = "record")] Used),
    State {},
}

/// What a request says besides the history.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    agent: String,
    account: String,
    instructions: String,
    prompt: String,
    tools: Vec<Object>,
    output: Object,
}

/// The fields of a target that make its key. Without any, the target is the key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    #[serde(default)]
    fields: Vec<String>,
}

/// How one tool call ended. The host classifies an exception, and the core words it for the model.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Used {
    #[serde(deserialize_with = "record")]
    left: Left,
    #[serde(default)]
    content: Value,
    /// The tool can hold or commit, so an absent result still means that something was done.
    #[serde(default)]
    acts: bool,
    /// An explicit refusal or error, which the model reads as it is.
    failure: Option<String>,
    /// What is wrong with the arguments that the model wrote.
    invalid: Option<String>,
    /// The type of any other exception. Its message could hold anything, so it stays in the host.
    unexpected: Option<String>,
    /// The reason of an unknown outcome that ended the tool.
    unknown: Option<String>,
}

/// Every effect of the run so far, and how the actions of one tool ended.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Left {
    #[serde(deserialize_with = "entries")]
    effects: BTreeMap<String, Effect>,
    unknown: Option<String>,
    refusal: Option<String>,
}

/// When to stop a run.
#[derive(Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    /// How often the model is asked. The run then stops with `limit`.
    turns: i64,
    /// How many tool calls the run can make. After that the model is told to answer.
    calls: i64,
    /// How many targets the run can propose.
    proposals: i64,
    /// The size of one request as canonical JSON. A larger one stops the run with `limit`.
    request_bytes: i64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            turns: 12,
            calls: 24,
            proposals: 4,
            request_bytes: 262_144,
        }
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Stopped {
    Limit,
    Refused,
    Truncated,
    Schema,
    Failed,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    id: String,
    tool: String,
    arguments: Value,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    #[serde(default, deserialize_with = "records")]
    calls: Vec<Call>,
    #[serde(default)]
    output: Value,
    #[serde(default, deserialize_with = "stopped")]
    stopped: Option<Stopped>,
    #[serde(default)]
    detail: String,
    #[serde(default)]
    raw: Value,
}

/// What the model hears back from one call.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    id: String,
    tool: String,
    content: Value,
    #[serde(default)]
    error: bool,
}

/// One turn of the model, the results of its calls in order, and a note on a wrong answer.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    #[serde(deserialize_with = "record")]
    reply: Reply,
    #[serde(default, deserialize_with = "records")]
    results: Vec<Answer>,
    #[serde(default)]
    note: String,
}

/// Something the run asked for, and what came of it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Effect {
    kind: String,
    target: String,
    promote_after_ms: Option<i64>,
    result: Option<String>,
    refusal: Option<String>,
    unknown: Option<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Proposal {
    action: String,
    target: Value,
}

/// What one step hands to the next. Two equal states continue in the same way.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    #[serde(default, deserialize_with = "records")]
    history: Vec<Exchange>,
    #[serde(default)]
    calls: i64,
    #[serde(default, deserialize_with = "entries")]
    effects: BTreeMap<String, Effect>,
    #[serde(default, deserialize_with = "entries")]
    proposals: BTreeMap<String, Proposal>,
    #[serde(default)]
    output: Value,
    #[serde(default, deserialize_with = "stopped")]
    stopped: Option<Stopped>,
    #[serde(default)]
    detail: String,
}

fn stepped(stop: bool) -> Value {
    json!({"stepped": {"stop": stop}})
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    #[serde(deserialize_with = "record")]
    limits: Limits,
    #[serde(deserialize_with = "record")]
    state: State,
}

impl Run {
    fn start(mut options: Object) -> Result<Self, String> {
        if !options.contains_key("limits") && !options.contains_key("state") {
            options = Object::from_iter([("limits".into(), Value::Object(options))]);
        }
        for name in ["limits", "state"] {
            options.entry(name).or_insert_with(|| json!({}));
        }
        Self::read(Value::Object(options))
    }

    fn read(value: Value) -> Result<Self, String> {
        let run: Self = record(value).map_err(|e| format!("invalid agent state: {e}"))?;
        for (name, limit, least) in [
            ("turns", run.limits.turns, 1),
            ("calls", run.limits.calls, 0),
            ("proposals", run.limits.proposals, 0),
            ("request_bytes", run.limits.request_bytes, 1),
        ] {
            if limit < least {
                return Err(format!("invalid agent limit for {name}"));
            }
        }
        if run.state.calls < 0 {
            return Err("calls must be a count".into());
        }
        Ok(run)
    }

    fn take(&mut self, event: Event) -> Result<Value, String> {
        match event {
            Event::Start(_) => Err("a run that has a state cannot start".into()),
            Event::Next { tools } => self.next(&tools),
            Event::Request { task } => self.request(&task),
            Event::Replied { reply } => Ok(self.replied(reply)),
            Event::Unanswered { reason } => Ok(self.stop(Stopped::Failed, reason)),
            Event::Accepted { output } => {
                self.state.output = output;
                Ok(stepped(true))
            }
            Event::Rejected { reason } => {
                let last = self.state.history.last_mut();
                last.ok_or("there is no answer to reject")?.note =
                    format!("That is not a valid answer. {reason}");
                Ok(stepped(false))
            }
            Event::Propose {
                action,
                by,
                payload,
            } => self.propose(action, &by.fields, &payload),
            Event::Used(used) => self.used(used),
            Event::State {} => Ok(json!({"state": self.state})),
        }
    }

    /// Run the next call of the last turn, or ask for another turn.
    fn next(&mut self, tools: &[String]) -> Result<Value, String> {
        if let Some(call) = self.pending() {
            if !tools.contains(&call.tool) {
                return self.told(json!(format!("There is no tool {}.", call.tool)), true);
            }
            if self.state.calls >= self.limits.calls {
                let told = "The limit on tool calls is reached. Give the final answer.";
                return self.told(json!(told), true);
            }
            return Ok(json!({"use": {"call": call}}));
        }
        let turns = self.limits.turns;
        if self.state.history.len() as i64 >= turns {
            let last = self.state.history.last();
            let note = last.map(|last| last.note.clone()).unwrap_or_default();
            return Ok(if note.is_empty() {
                self.stop(Stopped::Limit, format!("no answer in {turns} turns"))
            } else {
                self.stop(Stopped::Schema, note)
            });
        }
        Ok(json!({"prepare": {}}))
    }

    /// Write the request for another turn. Absent values are nulls in its canonical text.
    fn request(&mut self, task: &Task) -> Result<Value, String> {
        let mut request = json!(task);
        request["history"] = json!(self.state.history);
        let request = values::render(&request)?;
        let size = request.len();
        if size as i64 > self.limits.request_bytes {
            let detail = format!("the request reached {size} bytes");
            return Ok(self.stop(Stopped::Limit, detail));
        }
        Ok(json!({"ask": {"request": request}}))
    }

    fn replied(&mut self, reply: Reply) -> Value {
        if let Some(reason) = reply.stopped {
            return self.stop(reason, reply.detail);
        }
        let next = if reply.calls.is_empty() {
            json!({"check": {"output": reply.output}})
        } else {
            stepped(false)
        };
        self.state.history.push(Exchange {
            reply,
            results: Vec::new(),
            note: String::new(),
        });
        next
    }

    /// Record a target for the workflow, and return what the model hears. The last one for a key counts.
    fn propose(&mut self, action: String, by: &[String], payload: &str) -> Result<Value, String> {
        let target = values::parse(payload)?;
        if values::render(&target)? != payload {
            return Err("expected canonical JSON".into());
        }
        let key = format!("{action}/{}", values::identity_key(by, &target)?);
        let proposal = Proposal { action, target };
        let proposals = &mut self.state.proposals;
        let limit = self.limits.proposals;
        if !proposals.contains_key(&key) && proposals.len() as i64 >= limit {
            return Err(format!("A run can make {limit} proposals."));
        }
        Ok(match proposals.insert(key.clone(), proposal.clone()) {
            Some(earlier) if earlier != proposal => json!(format!(
                "{PROPOSED} It replaces the earlier proposal for {key}."
            )),
            _ => json!(PROPOSED),
        })
    }

    /// Take what a tool returned, or why it failed.
    ///
    /// The model also hears of an action that failed without the tool looking at it. It always hears
    /// of an unknown outcome, because it must not try something else in its place. One warning covers
    /// the outcome that ended the tool and the one that it never looked at.
    fn used(&mut self, used: Used) -> Result<Value, String> {
        let left = used.left;
        let failure = match (used.failure, used.invalid, used.unexpected) {
            (failure, None, None) => failure,
            (None, Some(reason), None) => Some(format!("Invalid arguments. {reason}")),
            (None, None, Some(name)) => Some(format!("The tool failed with {name}.")),
            _ => return Err("a tool call fails in one way".into()),
        };
        let unknown = match (used.unknown, left.unknown) {
            (Some(raised), Some(missed)) if raised != missed => Some(format!("{raised}; {missed}")),
            (raised, missed) => raised.or(missed),
        };
        self.state.effects = left.effects;
        let failure = match (failure, unknown, left.refusal) {
            (Some(failure), Some(unknown), _) => Some(format!("{failure} {UNKNOWN} ({unknown})")),
            (None, Some(unknown), _) => Some(format!("{UNKNOWN} ({unknown})")),
            (None, None, Some(refusal)) if refusal.is_empty() => {
                Some("The action was refused.".into())
            }
            (None, None, refusal) => refusal,
            (failure, None, _) => failure,
        };
        match failure {
            Some(failure) => self.told(Value::String(failure), true),
            None if used.acts && used.content.is_null() => self.told(json!("Done."), false),
            None => self.told(used.content, false),
        }
    }

    /// The next call of the last turn without a result.
    fn pending(&self) -> Option<Call> {
        let last = self.state.history.last()?;
        last.reply.calls.get(last.results.len()).cloned()
    }

    fn told(&mut self, content: Value, error: bool) -> Result<Value, String> {
        let Call { id, tool, .. } = self.pending().ok_or("a result answers a call")?;
        if let Some(last) = self.state.history.last_mut() {
            last.results.push(Answer {
                id,
                tool,
                content,
                error,
            });
        }
        self.state.calls = self.state.calls.saturating_add(1);
        Ok(stepped(false))
    }

    fn stop(&mut self, reason: Stopped, detail: String) -> Value {
        self.state.stopped = Some(reason);
        self.state.detail = detail;
        stepped(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn begin(options: Value) -> Value {
        step(Value::Null, json!({"start": options})).unwrap().0
    }

    fn fails(state: &Value, event: Value, expected: &str) {
        assert_eq!(step(state.clone(), event).unwrap_err(), expected);
    }

    /// Serde words these messages. The test fixes only the part that names the mistake.
    fn malformed(state: &Value, event: Value, expected: &str) {
        let error = step(state.clone(), event).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }

    #[test]
    fn start_takes_limits_directly_or_with_a_state() {
        let defaults = json!({"turns": 12, "calls": 24, "proposals": 4, "request_bytes": 262_144});
        assert_eq!(begin(json!({}))["limits"], defaults);
        assert_eq!(
            begin(json!({"turns": 2})),
            begin(json!({"limits": {"turns": 2}}))
        );

        // The state that a step returns starts the next one.
        let reply = json!({"calls": [{"id": "c1", "tool": "look", "arguments": null}]});
        let (state, _) = step(begin(json!({})), json!({"replied": {"reply": reply}})).unwrap();
        let (_, saved) = step(state.clone(), json!({"state": {}})).unwrap();
        assert_eq!(begin(json!({"state": saved["state"]})), state);
    }

    #[test]
    fn malformed_events_are_errors() {
        let state = begin(json!({}));
        for (event, expected) in [
            (json!(1), "invalid type"),
            (json!({}), "single key"),
            (json!({"state": {}, "next": {}}), "single key"),
            (json!({"next": null}), "expected struct variant"),
            (json!({"next": {}}), "missing field `tools`"),
            (json!({"next": {"tools": [1]}}), "expected a string"),
            (json!({"stop": {}}), "unknown variant `stop`"),
            (json!({"state": {"x": 1}}), "unknown field `x`"),
            (json!({"used": {"left": []}}), "expected a map"),
            (json!({"used": [{"effects": {}}]}), "expected a map"),
            (
                json!({"used": {"left": {"effects": {}}, "acts": null}}),
                "expected a boolean",
            ),
        ] {
            malformed(&state, event, expected);
        }
        let partial = json!({"id": "c1", "tool": "look"});
        for (reply, expected) in [
            (json!([]), "expected a map"),
            (json!({"calls": null}), "expected a sequence"),
            (json!({"calls": [["c1", "look", {}]]}), "expected a map"),
            (json!({"calls": [partial]}), "missing field `arguments`"),
            (json!({"stopped": "bored"}), "unknown variant `bored`"),
            (json!({"stopped": {"limit": null}}), "expected a string"),
        ] {
            malformed(&state, json!({"replied": {"reply": reply}}), expected);
        }
    }

    #[test]
    fn events_out_of_order_are_errors() {
        let state = begin(json!({}));
        let next = json!({"next": {"tools": []}});
        fails(&Value::Null, next, "a run begins with start");
        for (event, expected) in [
            (json!({"start": {}}), "a run that has a state cannot start"),
            (
                json!({"used": {"left": {"effects": {}}}}),
                "a result answers a call",
            ),
            (
                json!({"rejected": {"reason": "no"}}),
                "there is no answer to reject",
            ),
        ] {
            fails(&state, event, expected);
        }
    }

    #[test]
    fn malformed_states_and_limits_are_errors() {
        let next = json!({"next": {"tools": []}});
        for (limits, state, expected) in [
            (json!([]), json!({}), "expected a map"),
            (json!({}), json!([]), "expected a map"),
            (json!({}), json!({"history": {}}), "expected a sequence"),
            (json!({}), json!({"calls": -1}), "calls must be a count"),
        ] {
            let state = json!({"limits": limits, "state": state});
            malformed(&state, next.clone(), expected);
        }
        malformed(&json!([]), next.clone(), "expected a map");
        malformed(&json!({}), next, "missing field `limits`");

        let start = |turns: Value| json!({"start": {"turns": turns}});
        fails(
            &Value::Null,
            start(json!(0)),
            "invalid agent limit for turns",
        );
        for bad in [json!(1.0), json!(true), json!("1"), Value::Null] {
            malformed(&Value::Null, start(bad), "expected i64");
        }
        let misspelled = json!({"start": {"turn": 1}});
        malformed(&Value::Null, misspelled, "unknown field `turn`");
    }

    #[test]
    fn a_proposal_needs_canonical_text_and_a_key() {
        let state = begin(json!({}));
        let propose = |fields: Value, payload: &str| json!({"propose": {"action": "buy", "by": {"fields": fields}, "payload": payload}});
        fails(&state, propose(json!([]), "a"), "invalid JSON");
        fails(
            &state,
            propose(json!([]), "{\"b\":1,\"a\":2}"),
            "expected canonical JSON",
        );
        fails(&state, propose(json!([]), "\"\""), "a key cannot be empty");
        for payload in ["{}", "1", "{\"sku\":1.0}"] {
            fails(
                &state,
                propose(json!(["sku"]), payload),
                "expected text or an integer in the key",
            );
        }

        let event = propose(json!(["order", "sku"]), "{\"order\":\"a/b\",\"sku\":-7}");
        let (state, told) = step(state, event).unwrap();
        assert_eq!(told, PROPOSED);
        assert_eq!(
            state["state"]["proposals"]["buy/a~1b/-7"]["action"],
            json!("buy")
        );
    }

    /// A run whose model has asked for one tool call.
    fn called() -> Value {
        let reply = json!({"calls": [{"id": "c1", "tool": "buy", "arguments": {}}]});
        let (state, _) = step(begin(json!({})), json!({"replied": {"reply": reply}})).unwrap();
        state
    }

    /// Send `used` with these fields and this end of its actions, and check what the model hears.
    fn hears(mut used: Value, mut left: Value, content: Value, error: bool) {
        left["effects"] = json!({});
        used["left"] = left;
        let (state, _) = step(called(), json!({"used": used.clone()})).unwrap();
        assert_eq!(
            state["state"]["history"][0]["results"][0],
            json!({"id": "c1", "tool": "buy", "content": content, "error": error}),
            "{used}"
        );
    }

    #[test]
    fn only_a_tool_that_acts_is_done_without_a_result() {
        for (used, content) in [
            (json!({}), Value::Null),
            (json!({"content": null, "acts": false}), Value::Null),
            (json!({"acts": true}), json!("Done.")),
            (json!({"content": null, "acts": true}), json!("Done.")),
            (json!({"content": false, "acts": true}), json!(false)),
            (json!({"content": "", "acts": true}), json!("")),
        ] {
            hears(used, json!({}), content, false);
        }
    }

    #[test]
    fn a_failure_is_worded_by_its_kind() {
        let sold_out = json!({"refusal": "sold out"});
        let bug = "The tool failed with KeyError.";
        for (used, left, content) in [
            (json!({"failure": "No dock."}), json!({}), "No dock."),
            (
                json!({"invalid": "sku: missing"}),
                json!({}),
                "Invalid arguments. sku: missing",
            ),
            (
                json!({"unexpected": "KeyError", "acts": true}),
                json!({}),
                bug,
            ),
            (json!({"unexpected": "KeyError"}), sold_out.clone(), bug),
            (json!({"acts": true}), sold_out, "sold out"),
            (
                json!({"content": "ok"}),
                json!({"refusal": ""}),
                "The action was refused.",
            ),
        ] {
            hears(used, left, json!(content), true);
        }
        let both = json!({"used": {"left": {"effects": {}}, "invalid": "a", "unexpected": "B"}});
        fails(&called(), both, "a tool call fails in one way");
    }

    #[test]
    fn an_unknown_outcome_gets_one_warning_with_each_reason() {
        let lost = json!({"unknown": "lost"});
        for (used, left, before, reasons) in [
            (lost.clone(), json!({}), "", "lost"),
            (json!({"acts": true}), lost.clone(), "", "lost"),
            (lost.clone(), lost.clone(), "", "lost"),
            (
                lost.clone(),
                json!({"unknown": "timed out"}),
                "",
                "lost; timed out",
            ),
            // An unknown outcome counts for more than a refusal, and it follows a failure.
            (lost.clone(), json!({"refusal": "sold out"}), "", "lost"),
            (
                json!({"unexpected": "KeyError"}),
                lost,
                "The tool failed with KeyError. ",
                "lost",
            ),
        ] {
            let content = format!("{before}{UNKNOWN} ({reasons})");
            hears(used, left, json!(content), true);
        }
    }
}
