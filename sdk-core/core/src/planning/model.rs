//! Translate one turn of a model to and from the JSON of its provider. The host does the transport.
//!
//! ```text
//! start {provider, model, effort, max_tokens}   ready {version}
//! request {request}                             send {body}
//! response {body}                               reply {reply, usage} or failure {message}
//! status {code}                                 retry {} or failure {message}
//! bound {request, max_tokens}                   bound {units}, which needs no start
//! ```
//!
//! The state is the settings alone, so only `start` changes it. A failure is final: asking again
//! cannot help. An error means that the host sent something that breaks this contract.
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{command, known, text};
use crate::values;

/// Room for what a provider adds to a request, such as its own instructions for using tools.
const OVERHEAD: i64 = 2_000;
/// Statuses below 500 that can succeed when the host asks again.
const TRANSIENT: [i64; 3] = [408, 409, 429];
/// The string formats that Claude enforces.
const FORMATS: [&str; 10] = [
    "date-time",
    "time",
    "date",
    "duration",
    "email",
    "hostname",
    "uri",
    "ipv4",
    "ipv6",
    "uuid",
];

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Provider {
    OpenAI,
    Anthropic,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    provider: Provider,
    model: String,
    effort: Option<String>,
    max_tokens: i64,
}

/// What a response amounts to.
enum Turn {
    Reply(Value),
    Failure(String),
}

pub(super) fn step(state: Value, event: Value) -> Result<(Value, Value), String> {
    let (name, body) = command(event)?;
    match name.as_str() {
        "bound" => {
            let next = bound(&body)?;
            return Ok((state, next));
        }
        "start" if state.is_null() => return start(body),
        "start" => return Err("the model has already started".into()),
        "request" | "response" | "status" if state.is_null() => {
            return Err("the model has not started".into());
        }
        _ => {}
    }
    let settings =
        Settings::deserialize(&state).map_err(|e| format!("invalid model state: {e}"))?;
    let next = match name.as_str() {
        "request" => {
            known(&body, &["request"])?;
            let request = checked(&body)?;
            let body = match settings.provider {
                Provider::OpenAI => ask_openai(&settings, request)?,
                Provider::Anthropic => ask_anthropic(&settings, request)?,
            };
            json!({"send": {"body": body}})
        }
        "response" => {
            known(&body, &["body"])?;
            let body = body.get("body").ok_or("a response needs a body")?;
            response(settings.provider, body.clone())?
        }
        "status" => {
            known(&body, &["code"])?;
            status(settings.provider, integer(&body, "code")?)?
        }
        _ => return Err(format!("unknown model event: {name}")),
    };
    Ok((state, next))
}

fn start(body: Value) -> Result<(Value, Value), String> {
    let mut settings =
        Settings::deserialize(body).map_err(|e| format!("invalid model settings: {e}"))?;
    if settings.max_tokens < 1 {
        return Err("max_tokens must be positive".into());
    }
    let provider = match settings.provider {
        Provider::OpenAI => "openai",
        Provider::Anthropic => {
            settings.effort.get_or_insert_with(|| "medium".into());
            "anthropic"
        }
    };
    // A change to a setting changes the version of the observable.
    let version = format!(
        "{provider}-1/{}/{}/{}",
        settings.model,
        settings.effort.as_deref().unwrap_or("None"),
        settings.max_tokens
    );
    Ok((json!(settings), json!({"ready": {"version": version}})))
}

/// The most tokens a turn can use. A token is at least one byte of the request.
fn bound(body: &Value) -> Result<Value, String> {
    known(body, &["request", "max_tokens"])?;
    let max_tokens = integer(body, "max_tokens")?;
    if max_tokens < 0 {
        return Err("max_tokens must be a count".into());
    }
    let size = values::render(checked(body)?)?.len() as i64;
    let units = max_tokens.checked_add(size + OVERHEAD);
    Ok(json!({"bound": {"units": units.ok_or("a bound has at most 64 bits")?}}))
}

fn status(provider: Provider, code: i64) -> Result<Value, String> {
    if code < 300 {
        return Err("a status event reports a request that did not succeed".into());
    }
    if code >= 500 || TRANSIENT.contains(&code) {
        return Ok(json!({"retry": {}}));
    }
    let name = match provider {
        Provider::OpenAI => "OpenAI",
        Provider::Anthropic => "Anthropic",
    };
    Ok(failure(format!(
        "{name} refused the request with status {code}"
    )))
}

/// The request of an event, with every field present. No provider sees `agent` and `account`.
fn checked(body: &Value) -> Result<&Value, String> {
    let request = body.get("request").ok_or("missing request")?;
    let texts = ["agent", "account", "instructions", "prompt"];
    known(
        request,
        &[&texts[..], &["history", "tools", "output"]].concat(),
    )?;
    for name in texts {
        text(request, name)?;
    }
    list(request, "history")?;
    list(request, "tools")?;
    if !request["output"].is_object() {
        return Err("the output of a request is a JSON schema".into());
    }
    Ok(request)
}

/// The body for the Responses API. Nothing is stored there, so the request is the whole context.
fn ask_openai(settings: &Settings, request: &Value) -> Result<Value, String> {
    let mut input = Vec::from([json!({"role": "user", "content": request["prompt"]})]);
    for past in list(request, "history")? {
        // The turn goes back exactly as it came, including encrypted reasoning.
        input.extend_from_slice(list(&past["reply"], "raw")?);
        for result in list(past, "results")? {
            let output = if failed(result)? {
                spoken(&json!({"error": result["content"]}))?
            } else {
                spoken(&result["content"])?
            };
            let id = text(result, "id")?;
            input.push(json!({"type": "function_call_output", "call_id": id, "output": output}));
        }
        let note = text(past, "note")?;
        if !note.is_empty() {
            input.push(json!({"role": "user", "content": note}));
        }
    }
    let format = json!({
        "type": "json_schema", "name": "answer", "schema": request["output"], "strict": false,
    });
    let mut body = json!({
        "model": settings.model,
        "store": false,
        "max_output_tokens": settings.max_tokens,
        "instructions": request["instructions"],
        "input": input,
        "text": {"format": format},
    });
    if let Some(effort) = &settings.effort {
        body["include"] = json!(["reasoning.encrypted_content"]);
        body["reasoning"] = json!({"effort": effort});
    }
    let tools = tools(request, |name, description, parameters| {
        json!({
            "type": "function", "name": name, "description": description,
            "parameters": parameters, "strict": false,
        })
    })?;
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    Ok(body)
}

/// The body for the Messages API. Claude signs its thinking, so the conversation only grows.
fn ask_anthropic(settings: &Settings, request: &Value) -> Result<Value, String> {
    let mut messages = Vec::from([json!({"role": "user", "content": request["prompt"]})]);
    for past in list(request, "history")? {
        messages.push(json!({"role": "assistant", "content": list(&past["reply"], "raw")?}));
        let mut results = Vec::new();
        for result in list(past, "results")? {
            results.push(json!({
                "type": "tool_result",
                "tool_use_id": text(result, "id")?,
                "content": spoken(&result["content"])?,
                "is_error": failed(result)?,
            }));
        }
        let content = if results.is_empty() {
            json!(text(past, "note")?)
        } else {
            json!(results)
        };
        messages.push(json!({"role": "user", "content": content}));
    }
    let format = json!({"type": "json_schema", "schema": transform(&request["output"])?});
    let mut body = json!({
        "model": settings.model,
        "max_tokens": settings.max_tokens,
        "system": request["instructions"],
        "messages": messages,
        "thinking": {"type": "adaptive"},
        "output_config": {"effort": settings.effort, "format": format},
        "cache_control": {"type": "ephemeral"},
    });
    let tools = tools(
        request,
        |name, description, parameters| json!({"name": name, "description": description, "input_schema": parameters}),
    )?;
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    Ok(body)
}

fn tools(
    request: &Value,
    write: impl Fn(&str, &str, &Value) -> Value,
) -> Result<Vec<Value>, String> {
    let tools = list(request, "tools")?.iter();
    tools
        .map(|tool| {
            known(tool, &["name", "description", "parameters"])?;
            let parameters = tool.get("parameters").ok_or("a tool needs parameters")?;
            Ok(write(
                text(tool, "name")?,
                text(tool, "description")?,
                parameters,
            ))
        })
        .collect()
}

/// Read a response given as JSON or as its original text.
///
/// Only text can carry an integer beyond 64 bits as far as here. The model wrote it, so the turn
/// stops with `schema` and still reports its usage.
fn response(provider: Provider, body: Value) -> Result<Value, String> {
    let (body, broken) = match body {
        Value::String(raw) => match read(&raw).ok_or("the response is not JSON")? {
            Ok(body) => (body, None),
            Err(reason) => match serde_json::from_str(&raw) {
                Ok(body) => (body, Some(reason)),
                Err(_) => return Ok(replied(stopped("schema", &reason), None)),
            },
        },
        body => (body, None),
    };
    let (turn, usage) = match provider {
        Provider::OpenAI => (read_openai(&body)?, body["usage"]["total_tokens"].as_i64()),
        Provider::Anthropic => (read_anthropic(&body)?, anthropic_usage(&body)),
    };
    let reply = match turn {
        Turn::Reply(reply) => reply,
        Turn::Failure(message) => return Ok(failure(message)),
    };
    if reply["raw"].is_null() {
        return Ok(replied(reply, usage));
    }
    // The planner wraps the reply in three levels, and the whole value has to fit.
    let broken = broken.or_else(|| values::render(&json!([[[&reply]]])).err());
    Ok(match broken {
        Some(reason) => replied(stopped("schema", &reason), usage),
        None => replied(reply, usage),
    })
}

fn read_openai(body: &Value) -> Result<Turn, String> {
    match body["status"].as_str() {
        Some("completed") => {}
        Some("incomplete") => {
            let details = &body["incomplete_details"];
            let reason = if details.is_null() {
                "incomplete"
            } else {
                details["reason"].as_str().unwrap_or_default()
            };
            let kind = if reason == "content_filter" {
                "refused"
            } else {
                "truncated"
            };
            return Ok(Turn::Reply(stopped(kind, reason)));
        }
        other => {
            let status = other.unwrap_or("None");
            return Ok(Turn::Failure(format!("the response ended as {status}")));
        }
    }
    let raw = list(body, "output")?;
    let mut parts: Vec<&Value> = Vec::new();
    for message in typed(raw, "message") {
        parts.extend(list(message, "content")?);
    }
    if let Some(part) = typed(parts.iter().copied(), "refusal").first() {
        return Ok(Turn::Reply(stopped("refused", text(part, "refusal")?)));
    }
    let mut calls = Vec::new();
    for call in typed(raw, "function_call") {
        let arguments = match parsed(text(call, "arguments")?) {
            Ok(arguments) => arguments,
            Err(reason) => return Ok(Turn::Reply(stopped("schema", &reason))),
        };
        calls.push(json!({
            "id": text(call, "call_id")?, "tool": text(call, "name")?, "arguments": arguments,
        }));
    }
    if !calls.is_empty() {
        return Ok(Turn::Reply(reply(calls, Value::Null, raw)));
    }
    let mut answer = String::new();
    for part in typed(parts, "output_text") {
        answer.push_str(text(part, "text")?);
    }
    Ok(Turn::Reply(answered(&answer, raw)))
}

/// Check why the message ended before using any of it. A cut-off tool call can look complete.
fn read_anthropic(body: &Value) -> Result<Turn, String> {
    let reason = body["stop_reason"].as_str().unwrap_or("None");
    let kind = match reason {
        "refusal" => Some("refused"),
        "max_tokens" | "model_context_window_exceeded" => Some("truncated"),
        "schema_enforcement_failed" => Some("schema"),
        _ => None,
    };
    if let Some(kind) = kind {
        return Ok(Turn::Reply(stopped(kind, reason)));
    }
    let raw = list(body, "content")?;
    let mut calls = Vec::new();
    if reason == "tool_use" {
        for call in typed(raw, "tool_use") {
            calls.push(json!({
                "id": text(call, "id")?, "tool": text(call, "name")?, "arguments": call["input"],
            }));
        }
    }
    if !calls.is_empty() {
        return Ok(Turn::Reply(reply(calls, Value::Null, raw)));
    }
    let answer = match typed(raw, "text").last() {
        Some(block) => text(block, "text")?,
        None => "",
    };
    Ok(Turn::Reply(answered(answer, raw)))
}

/// Every input and output token. The count is provisional until there is a stop reason.
fn anthropic_usage(body: &Value) -> Option<i64> {
    if body["stop_reason"].is_null() {
        return None;
    }
    let count = |name: &str| body["usage"][name].as_i64();
    count("input_tokens")?
        .checked_add(count("cache_creation_input_tokens").unwrap_or(0))?
        .checked_add(count("cache_read_input_tokens").unwrap_or(0))?
        .checked_add(count("output_tokens")?)
}

fn answered(answer: &str, raw: &[Value]) -> Value {
    match parsed(answer) {
        Ok(output) => reply(Vec::new(), output, raw),
        Err(reason) => stopped("schema", &reason),
    }
}

fn reply(calls: Vec<Value>, output: Value, raw: &[Value]) -> Value {
    json!({"calls": calls, "output": output, "stopped": null, "detail": "", "raw": raw})
}

fn stopped(kind: &str, detail: &str) -> Value {
    json!({"calls": [], "output": null, "stopped": kind, "detail": detail, "raw": null})
}

fn replied(reply: Value, usage: Option<i64>) -> Value {
    json!({"reply": {"reply": reply, "usage": usage}})
}

fn failure(message: String) -> Value {
    json!({"failure": {"message": message}})
}

/// The JSON of an answer. Text that is not JSON fails its schema later, and the model hears why.
fn parsed(answer: &str) -> Result<Value, String> {
    read(answer).unwrap_or_else(|| Ok(answer.into()))
}

/// Distinguish plain text from JSON that cannot be represented as a portable value.
fn read(text: &str) -> Option<Result<Value, String>> {
    serde_json::from_str::<IgnoredAny>(text).ok()?;
    Some(values::parse(text))
}

/// Adapt a schema to what Claude enforces, as `transform_schema` of the Anthropic SDK does.
///
/// Everything else moves to the description, where the model can still read it. A second pass
/// changes nothing, so a host can also use the helper of its SDK.
fn transform(schema: &Value) -> Result<Value, String> {
    let mut rest = schema.as_object().ok_or("a schema is an object")?.clone();
    let mut strict = Map::new();
    if let Some(definitions) = take(&mut rest, "$defs") {
        strict.insert("$defs".into(), transform_fields(&definitions)?);
    }
    if let Some(reference) = take(&mut rest, "$ref") {
        strict.insert("$ref".into(), reference);
        if let Some(description) = take(&mut rest, "description") {
            strict.insert("description".into(), description);
        }
        return Ok(Value::Object(strict));
    }

    let mut kind = take(&mut rest, "type");
    let [any_of, one_of, all_of] = ["anyOf", "oneOf", "allOf"].map(|name| {
        let variants = take(&mut rest, name)?;
        variants.as_array().cloned()
    });
    let primitive = |value: &Value| !value.is_array() && !value.is_object();
    let choices = rest.get("enum").and_then(Value::as_array);
    if choices.is_some_and(|all| !all.is_empty() && all.iter().all(primitive)) {
        strict.extend(rest.remove_entry("enum"));
    }
    if rest.get("const").is_some_and(primitive) {
        strict.extend(rest.remove_entry("const"));
    }
    let literal = !strict.keys().all(|name| name == "$defs");
    if literal {
        kind = None;
    }
    let transform_all = |variants: Vec<Value>| -> Result<Value, String> {
        variants.iter().map(transform).collect()
    };
    if let Some(variants) = any_of.or(one_of) {
        strict.insert("anyOf".into(), transform_all(variants)?);
    } else if let Some(variants) = all_of {
        strict.insert("allOf".into(), transform_all(variants)?);
    } else if !literal {
        let kind = kind
            .clone()
            .ok_or("a schema for Claude needs a type, anyOf, oneOf, allOf, or literal values")?;
        strict.insert("type".into(), kind);
    }
    for name in ["description", "title"] {
        if let Some(value) = take(&mut rest, name) {
            strict.insert(name.into(), value);
        }
    }

    let is = |name: &str| match &kind {
        Some(Value::Array(kinds)) => kinds.iter().any(|kind| kind.as_str() == Some(name)),
        Some(kind) => kind.as_str() == Some(name),
        None => false,
    };
    // The SDK puts these back at the end, which shows in the order of the description.
    let mut unsupported = Vec::new();
    if is("object") {
        let fields = rest.remove("properties").unwrap_or_else(|| json!({}));
        strict.insert("properties".into(), transform_fields(&fields)?);
        rest.remove("additionalProperties");
        strict.insert("additionalProperties".into(), json!(false));
        if let Some(required) = take(&mut rest, "required") {
            strict.insert("required".into(), required);
        }
    }
    if is("string")
        && let Some(format) = take(&mut rest, "format")
    {
        match format.as_str() {
            Some("") => {}
            Some(name) if FORMATS.contains(&name) => {
                strict.insert("format".into(), format);
            }
            _ => unsupported.push(("format".into(), format)),
        }
    }
    if is("array") {
        if let Some(items) = take(&mut rest, "items") {
            strict.insert("items".into(), transform(&items)?);
        }
        if let Some(least) = take(&mut rest, "minItems") {
            if least.as_f64().is_some_and(|n| n == 0.0 || n == 1.0) {
                strict.insert("minItems".into(), least);
            } else {
                unsupported.push(("minItems".into(), least));
            }
        }
    }

    let mut hints = Vec::new();
    for (name, value) in rest.into_iter().chain(unsupported) {
        let value = match value {
            Value::String(text) => text,
            value => values::render(&value)?,
        };
        hints.push(format!("{name}: {value}"));
    }
    if !hints.is_empty() {
        let hints = format!("{{{}}}", hints.join(", "));
        let description = match strict.get("description").and_then(Value::as_str) {
            Some(description) => format!("{description}\n\n{hints}"),
            None => hints,
        };
        strict.insert("description".into(), description.into());
    }
    Ok(Value::Object(strict))
}

fn transform_fields(fields: &Value) -> Result<Value, String> {
    let fields = fields.as_object().ok_or("schemas by name are an object")?;
    fields
        .iter()
        .map(|(name, schema)| Ok((name.clone(), transform(schema)?)))
        .collect()
}

/// Remove a field. A null counts as absent.
fn take(fields: &mut Map<String, Value>, name: &str) -> Option<Value> {
    fields.remove(name).filter(|value| !value.is_null())
}

/// Send a text result verbatim and any other result as portable JSON.
fn spoken(content: &Value) -> Result<String, String> {
    match content {
        Value::String(text) => Ok(text.clone()),
        content => values::render(content),
    }
}

fn typed<'a>(items: impl IntoIterator<Item = &'a Value>, kind: &str) -> Vec<&'a Value> {
    let items = items.into_iter();
    items
        .filter(|item| item["type"].as_str() == Some(kind))
        .collect()
}

fn list<'a>(value: &'a Value, name: &str) -> Result<&'a Vec<Value>, String> {
    let found = value.get(name).and_then(Value::as_array);
    found.ok_or_else(|| format!("a model needs a list: {name}"))
}

fn integer(value: &Value, name: &str) -> Result<i64, String> {
    let found = value.get(name).and_then(Value::as_i64);
    found.ok_or_else(|| format!("a model needs an integer: {name}"))
}

fn failed(result: &Value) -> Result<bool, String> {
    let found = result.get("error").and_then(Value::as_bool);
    found.ok_or_else(|| "a tool result needs a boolean: error".into())
}
