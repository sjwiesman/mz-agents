//! Writes the declarations that models, loops, sagas and agents stand for.
//!
//! A host describes a loop `climb` once. The runtime knows only functions, so it gets two of them:
//!
//! ```text
//! climb        (position, state, inputs)          runs the body once
//! climb$range  (first, width, state, inputs)      calls climb and climb$range
//! ```
//!
//! State and inputs travel as JSON text, and both functions return whether the loop stopped, the next
//! position and the state there. The settings of `climb` say what the text holds. An agent `buyer` is a
//! loop `buyer$turn` and a function `buyer` that runs it.
//!
//! Every type here is written out without definitions. The builder replaces references anyway, so the
//! artifact is the same, and no name of the core can collide with a definition of the application.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet},
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};

use prost::Message;
use serde_json::{Map, Value, json};

use crate::{
    proto::{
        mz_workflows::host::{
            Agent, Expansion, Grants, Limits, Loop, Model, Saga, Tool, agent::Subject,
        },
        mz_workflows_contracts::{
            self as pb, Definition, Schema, Type, action, function,
            r#type::{Kind, Scalar},
        },
    },
    registration::{finish, normalized},
    values,
};

type Result<T = ()> = core::result::Result<T, String>;

const MODEL_TIMEOUT_MS: i64 = 120_000;
const PROPOSAL: &str = "\n\nThis proposes a change for review. It does not carry it out.";

/// Expand a serialized `Expansion` and build it into a serialized `BuildResult`.
pub fn expand(request: &[u8]) -> Vec<u8> {
    finish(application(request))
}

/// The builder reports duplicate and unknown names, so this only checks what its input cannot show.
fn application(raw: &[u8]) -> Result<pb::Application> {
    let request = Expansion::decode(raw).map_err(|_| "the request is not an expansion")?;
    // Decoding drops unknown fields, which could change what the application means.
    if request.encode_to_vec() != raw {
        return Err("the request has unknown fields or a noncanonical encoding".into());
    }
    let mut app = request.application.ok_or("an application is required")?;
    let loops: BTreeSet<_> = request.loops.iter().map(|of| of.name.clone()).collect();
    let models: BTreeSet<_> = request.models.iter().map(|of| of.name.clone()).collect();

    for function in &mut app.functions {
        add_ranges(&mut function.calls, &loops);
    }
    app.observables
        .extend(request.models.into_iter().map(observable));
    for of in request.loops {
        let name = of.name.clone();
        add_loop(&mut app, of, &loops).map_err(|error| format!("loop {name}: {error}"))?;
    }
    for of in request.sagas {
        let name = of.name.clone();
        add_saga(&mut app, of).map_err(|error| format!("saga {name}: {error}"))?;
    }
    let mut tools = Vec::new();
    for mut of in request.agents {
        for tool in &mut of.tools {
            let grants = tidy(tool.grants.take(), &loops);
            tool.grants = Some(grants.clone());
            tools.push((format!("agent {}: tool {}", of.name, tool.name), grants));
        }
        let name = of.name.clone();
        add_agent(&mut app, of, &models).map_err(|error| format!("agent {name}: {error}"))?;
    }
    // A tool can call any other agent, so every function has to exist by now.
    for (tool, grants) in tools {
        check_calls(&app, &grants).map_err(|error| format!("{tool}: {error}"))?;
    }
    Ok(app)
}

fn observable(model: Model) -> pb::Observable {
    pb::Observable {
        name: model.name,
        version: model.version,
        args: Some(schema(tuple(vec![request()]))),
        result: Some(schema(model_reply())),
        timeout_ms: model.timeout_ms.unwrap_or(MODEL_TIMEOUT_MS),
        ttl_ms: 0,
        rules: model.rules,
    }
}

fn add_loop(app: &mut pb::Application, of: Loop, loops: &BTreeSet<String>) -> Result {
    let grants = tidy(of.grants, loops);
    check_direct(app, &grants.commit)?;
    let state = normalized(of.state).map_err(|error| format!("state: {error}"))?;
    let inputs = normalized(of.inputs).map_err(|error| format!("inputs: {error}"))?;
    add_steps(app, &of.name, grants, &state, &inputs, Value::Null);
    Ok(())
}

/// Add the function of a step and the function of its ranges.
fn add_steps(
    app: &mut pb::Application,
    name: &str,
    grants: Grants,
    state: &Schema,
    inputs: &Schema,
    body: Value,
) {
    let range = Grants {
        calls: steps(name),
        maintain: grants.maintain.clone(),
        commit: grants.commit.clone(),
        ..Default::default()
    };
    let reached = || schema(tuple(vec![scalar(Scalar::Boolean), integer(), text()]));
    let args = schema(tuple(vec![integer(), text(), text()]));
    let mut step = function(name.into(), compute(args), reached(), grants);
    step.settings = json!({
        "state": schema_json(state),
        "inputs": schema_json(inputs),
        "body": body,
    })
    .to_string();
    let args = schema(tuple(vec![integer(), integer(), text(), text()]));
    app.functions.push(step);
    app.functions
        .push(function(range_name(name), compute(args), reached(), range));
}

fn add_saga(app: &mut pb::Application, of: Saga) -> Result {
    let mut commit = Vec::new();
    for name in of.actions {
        let inverse = inverse(&name);
        commit.extend([name, inverse.name.clone()]);
        // Another saga or the host can have it already. A different action of that name is a duplicate.
        if !app.actions.contains(&inverse) {
            app.actions.push(inverse);
        }
    }
    unique(&mut commit);
    let (value, definitions) = open(of.value).map_err(|error| format!("value: {error}"))?;
    let status = |name: &str| literal(&[name]);
    let root = union(vec![
        record(vec![("status", status("succeeded")), ("value", value)]),
        record(vec![
            ("failed_action", text()),
            ("reason", text()),
            ("status", status("compensated")),
        ]),
        record(vec![
            ("compensation", text()),
            ("failed_action", text()),
            ("reason", text()),
            ("status", status("blocked")),
        ]),
    ]);
    let grants = Grants {
        commit,
        ..Default::default()
    };
    let result = Schema {
        root: Some(root),
        definitions,
    };
    app.functions
        .push(function(of.name, workflow(of.over), result, grants));
    Ok(())
}

fn inverse(action: &str) -> pb::Action {
    pb::Action {
        name: format!("{action}$compensate"),
        target: Some(schema(record(vec![
            ("operation", text()),
            ("receipt", text()),
            ("target", text()),
        ]))),
        identity: Some(pb::Identity {
            fields: vec!["operation".into()],
        }),
        kind: Some(action::Kind::Inverse(pb::Inverse {
            action: action.into(),
        })),
    }
}

/// The grants of the tools are tidy already.
fn add_agent(app: &mut pb::Application, of: Agent, models: &BTreeSet<String>) -> Result {
    if !models.contains(&of.model) {
        return Err(format!("unknown model: {}", of.model));
    }
    let mut used = Grants {
        observes: vec![of.model.clone()],
        ..Default::default()
    };
    let mut specs = Vec::new();
    let mut permissions = Map::new();
    for tool in of.tools {
        let grants = tool.grants.clone().unwrap_or_default();
        let name = tool.name.clone();
        let spec = check_tool(app, tool, &grants, &mut permissions)
            .map_err(|error| format!("tool {name}: {error}"))?;
        specs.push(spec);
        for (all, more) in lists(&mut used).into_iter().zip(lists(&mut grants.clone())) {
            all.append(more);
        }
    }
    lists(&mut used).into_iter().for_each(unique);

    let output_schema =
        json_object(&of.output_json_schema).map_err(|error| format!("output schema: {error}"))?;
    let body = json!([
        of.model,
        of.instructions,
        specs,
        output_schema,
        limits(of.limits.unwrap_or_default())?,
        permissions,
    ]);
    let turn = format!("{}$turn", of.name);
    let mut grants = Grants {
        calls: steps(&turn),
        ..Default::default()
    };
    let kind = match of.subject.ok_or("an agent needs a view or a case")? {
        Subject::Over(view) => {
            grants.maintain = of.maintain;
            grants.commit = of.commit;
            unique(&mut grants.maintain);
            unique(&mut grants.commit);
            check_direct(app, &grants.commit)?;
            workflow(view)
        }
        Subject::Case(case) => {
            if !of.maintain.is_empty() || !of.commit.is_empty() {
                return Err("list the actions on the workflow that runs it".into());
            }
            grants.maintain = used.maintain.clone();
            grants.commit = used.commit.clone();
            let (case, definitions) = open(Some(case)).map_err(|error| format!("case: {error}"))?;
            compute(Schema {
                root: Some(tuple(vec![case, text()])),
                definitions,
            })
        }
    };
    let inputs = schema(record(vec![("case", text()), ("prompt", text())]));
    add_steps(app, &turn, used, &agent_state(), &inputs, body);

    let (output, definitions) = open(of.output).map_err(|error| format!("output: {error}"))?;
    let result = Schema {
        root: Some(record(vec![
            ("detail", text()),
            ("output", optional(output)),
            ("proposals", list(proposed())),
            ("stopped", optional(stopped())),
        ])),
        definitions,
    };
    app.functions.push(function(of.name, kind, result, grants));
    Ok(())
}

/// Return what the model gets to see of a tool, and record what the tool may do.
///
/// The step of an agent has the grants of all its tools together, so the settings list them by tool.
fn check_tool(
    app: &pb::Application,
    tool: Tool,
    grants: &Grants,
    permissions: &mut Map<String, Value>,
) -> Result<Value> {
    if tool.name.is_empty() || tool.description.is_empty() {
        return Err("a name and a description are required".into());
    }
    check_direct(app, &grants.commit)?;
    let mut description = tool.description;
    let mut proposes = Value::Null;
    if !tool.proposes.is_empty() {
        if *grants != Grants::default() {
            return Err("it proposes a target and cannot do anything else".into());
        }
        if !app
            .actions
            .iter()
            .any(|action| action.name == tool.proposes)
        {
            return Err(format!("unknown action: {}", tool.proposes));
        }
        check_direct(app, core::slice::from_ref(&tool.proposes))?;
        description.push_str(PROPOSAL);
        proposes = tool.proposes.into();
    }
    let parameters = json_object(&tool.parameters_json_schema)
        .map_err(|error| format!("parameters: {error}"))?;
    let spec = json!({"name": tool.name, "description": description, "parameters": parameters});
    let allowed = json!({
        "proposes": proposes,
        "views": grants.views,
        "outputs": grants.outputs,
        "calls": grants.calls,
        "observes": grants.observes,
        "maintain": grants.maintain,
        "commit": grants.commit,
    });
    match permissions.insert(tool.name, allowed) {
        Some(_) => Err("tool names must be unique".into()),
        None => Ok(spec),
    }
}

fn limits(of: Limits) -> Result<Value> {
    let limit = |name: &str, value: Option<i64>, default: i64, minimum: i64| {
        let value = value.unwrap_or(default);
        if value < minimum {
            return Err(format!("the limit for {name} is at least {minimum}"));
        }
        Ok(value)
    };
    Ok(json!({
        "turns": limit("turns", of.turns, 12, 1)?,
        "calls": limit("calls", of.calls, 24, 0)?,
        "proposals": limit("proposals", of.proposals, 4, 0)?,
        "request_bytes": limit("request_bytes", of.request_bytes, 262_144, 1)?,
    }))
}

/// Only a saga reverses an action. The builder already refuses to maintain an inverse.
fn check_direct(app: &pb::Application, names: &[String]) -> Result {
    let inverse = |action: &&pb::Action| matches!(action.kind, Some(action::Kind::Inverse(_)));
    let mut inverses = app.actions.iter().filter(inverse);
    match inverses.find(|action| names.contains(&action.name)) {
        Some(action) => Err(format!("only a saga can use {}", action.name)),
        None => Ok(()),
    }
}

/// A tool lists the actions of what it calls. The builder sees only the grants of all tools together.
fn check_calls(app: &pb::Application, grants: &Grants) -> Result {
    for used in app
        .functions
        .iter()
        .filter(|of| grants.calls.contains(&of.name))
    {
        for (needs, has) in [
            (&used.maintain, &grants.maintain),
            (&used.commit, &grants.commit),
        ] {
            if let Some(action) = needs.iter().find(|name| !has.contains(name)) {
                return Err(format!("list {action}, which {} uses", used.name));
            }
        }
    }
    Ok(())
}

fn range_name(step: &str) -> String {
    format!("{step}$range")
}

/// The calls of a function that runs a loop.
fn steps(name: &str) -> Vec<String> {
    vec![name.into(), range_name(name)]
}

/// Whoever calls a loop calls its ranges too.
fn add_ranges(calls: &mut Vec<String>, loops: &BTreeSet<String>) {
    let used = calls.iter().filter(|name| loops.contains(*name));
    let ranges: Vec<_> = used.map(|name| range_name(name)).collect();
    for range in ranges {
        if !calls.contains(&range) {
            calls.push(range);
        }
    }
}

fn tidy(grants: Option<Grants>, loops: &BTreeSet<String>) -> Grants {
    let mut grants = grants.unwrap_or_default();
    add_ranges(&mut grants.calls, loops);
    lists(&mut grants).into_iter().for_each(unique);
    grants
}

fn lists(of: &mut Grants) -> [&mut Vec<String>; 6] {
    [
        &mut of.views,
        &mut of.outputs,
        &mut of.calls,
        &mut of.observes,
        &mut of.maintain,
        &mut of.commit,
    ]
}

fn unique(names: &mut Vec<String>) {
    names.sort_unstable();
    names.dedup();
}

fn function(name: String, kind: function::Kind, result: Schema, grants: Grants) -> pb::Function {
    pb::Function {
        name,
        kind: Some(kind),
        result: Some(result),
        views: grants.views,
        outputs: grants.outputs,
        calls: grants.calls,
        observes: grants.observes,
        maintain: grants.maintain,
        commit: grants.commit,
        settings: String::new(),
    }
}

fn compute(args: Schema) -> function::Kind {
    function::Kind::Compute(pb::Compute { args: Some(args) })
}

fn workflow(over: String) -> function::Kind {
    function::Kind::Workflow(pb::Workflow { over })
}

/// A JSON object of the host. Canonicalizing it first rejects what the parser would change.
fn json_object(text: &str) -> Result<Value> {
    let canonical = values::canonical(text)?;
    match serde_json::from_str(&canonical) {
        Ok(Value::Object(object)) => Ok(Value::Object(object)),
        _ => Err("expected a JSON object".into()),
    }
}

/// The types of a schema, to put into a larger one.
fn open(schema: Option<Schema>) -> Result<(Type, Vec<Definition>)> {
    let schema = schema.unwrap_or_default();
    Ok((
        schema.root.ok_or("a schema is required")?,
        schema.definitions,
    ))
}

fn schema(root: Type) -> Schema {
    Schema {
        root: Some(root),
        definitions: Vec::new(),
    }
}

fn of(kind: Kind) -> Type {
    Type { kind: Some(kind) }
}

fn scalar(scalar: Scalar) -> Type {
    of(Kind::Scalar(scalar.into()))
}

fn any() -> Type {
    scalar(Scalar::Json)
}

fn integer() -> Type {
    of(Kind::Integer(pb::Integer::default()))
}

fn text() -> Type {
    of(Kind::Text(pb::Text::default()))
}

/// Plain words in order.
fn literal(words: &[&str]) -> Type {
    let values = words.iter().map(|word| format!("\"{word}\"")).collect();
    of(Kind::Literal(pb::Literal { values }))
}

fn list(item: Type) -> Type {
    of(Kind::List(Box::new(pb::List {
        item: Some(Box::new(item)),
        ..Default::default()
    })))
}

fn map(value: Type) -> Type {
    of(Kind::Map(Box::new(pb::Map {
        key: Some(Box::new(text())),
        value: Some(Box::new(value)),
        ..Default::default()
    })))
}

fn tuple(items: Vec<Type>) -> Type {
    of(Kind::Tuple(pb::Tuple { items }))
}

/// The fields are in order.
fn record(fields: Vec<(&str, Type)>) -> Type {
    let fields = fields.into_iter().map(|(name, of)| pb::Field {
        name: name.into(),
        r#type: Some(of),
    });
    of(Kind::Record(pb::Record {
        fields: fields.collect(),
    }))
}

fn union(options: Vec<Type>) -> Type {
    of(Kind::Union(pb::Union { options }))
}

fn optional(of: Type) -> Type {
    union(vec![of, scalar(Scalar::Null)])
}

fn named(name: &str) -> Type {
    of(Kind::Ref(name.into()))
}

// What a model gets and answers, and what an agent remembers of it.

fn call() -> Type {
    record(vec![("arguments", any()), ("id", text()), ("tool", text())])
}

fn call_result() -> Type {
    record(vec![
        ("content", any()),
        ("error", scalar(Scalar::Boolean)),
        ("id", text()),
        ("tool", text()),
    ])
}

fn reply(call: Type, stopped: Type) -> Type {
    record(vec![
        ("calls", list(call)),
        ("detail", text()),
        ("output", any()),
        ("raw", any()),
        ("stopped", optional(stopped)),
    ])
}

fn exchange(reply: Type, result: Type) -> Type {
    record(vec![
        ("note", text()),
        ("reply", reply),
        ("results", list(result)),
    ])
}

fn proposed() -> Type {
    record(vec![("action", text()), ("target", any())])
}

fn stopped() -> Type {
    literal(&["failed", "limit", "refused", "schema", "truncated"])
}

/// A provider can stop a turn for fewer reasons than an agent can stop a run.
fn model_reply() -> Type {
    reply(call(), literal(&["refused", "schema", "truncated"]))
}

fn request() -> Type {
    let tool = record(vec![
        ("description", text()),
        ("name", text()),
        ("parameters", map(any())),
    ]);
    record(vec![
        ("account", text()),
        ("agent", text()),
        ("history", list(exchange(model_reply(), call_result()))),
        ("instructions", text()),
        ("output", map(any())),
        ("prompt", text()),
        ("tools", list(tool)),
    ])
}

/// What one step of an agent hands to the next. It stays in the settings, where the builder keeps its
/// definitions.
fn agent_state() -> Schema {
    let effect = record(vec![
        ("kind", text()),
        ("promote_after_ms", optional(integer())),
        ("refusal", optional(text())),
        ("result", optional(text())),
        ("target", text()),
        ("unknown", optional(text())),
    ]);
    let definitions = BTreeMap::from([
        ("Call", call()),
        ("Effect", effect),
        ("Exchange", exchange(named("Reply"), named("Result"))),
        ("Proposed", proposed()),
        ("Reply", reply(named("Call"), named("Stopped"))),
        ("Result", call_result()),
        ("Stopped", stopped()),
    ]);
    let definitions = definitions.into_iter().map(|(name, of)| Definition {
        name: name.into(),
        r#type: Some(of),
    });
    Schema {
        root: Some(record(vec![
            ("calls", integer()),
            ("detail", text()),
            ("effects", map(named("Effect"))),
            ("history", list(named("Exchange"))),
            ("output", any()),
            ("proposals", map(named("Proposed"))),
            ("stopped", optional(named("Stopped"))),
        ])),
        definitions: definitions.collect(),
    }
}

// The JSON form that protobuf defines for a message, with the field names of the schema. It leaves out
// empty fields and writes a 64-bit integer as text.

fn schema_json(schema: &Schema) -> Value {
    let definitions = schema.definitions.iter();
    let definitions = definitions.map(|of| named_json(&of.name, of.r#type.as_ref()));
    present([
        ("root", schema.root.as_ref().map(type_json)),
        ("definitions", items(definitions)),
    ])
}

fn type_json(of: &Type) -> Value {
    let boxed = |of: &Option<Box<Type>>| of.as_deref().map(type_json);
    let (name, value) = match &of.kind {
        None => return json!({}),
        Some(Kind::Scalar(scalar)) => {
            let scalar = Scalar::try_from(*scalar).unwrap_or_default();
            ("scalar", scalar.as_str_name().into())
        }
        Some(Kind::Integer(of)) => {
            let bound = |value: Option<i64>| value.map(|value| value.to_string().into());
            let bounds = [
                ("minimum", bound(of.minimum)),
                ("maximum", bound(of.maximum)),
            ];
            ("integer", present(bounds))
        }
        Some(Kind::Text(of)) => ("text", present(sizes(of.min_length, of.max_length))),
        Some(Kind::Literal(of)) => {
            let values = of.values.iter().map(|value| value.as_str().into());
            ("literal", present([("values", items(values))]))
        }
        Some(Kind::List(of)) => {
            let [min, max] = sizes(of.min_length, of.max_length);
            ("list", present([("item", boxed(&of.item)), min, max]))
        }
        Some(Kind::Tuple(of)) => {
            let parts = items(of.items.iter().map(type_json));
            ("tuple", present([("items", parts)]))
        }
        Some(Kind::Map(of)) => {
            let [min, max] = sizes(of.min_length, of.max_length);
            let parts = [
                ("key", boxed(&of.key)),
                ("value", boxed(&of.value)),
                min,
                max,
            ];
            ("map", present(parts))
        }
        Some(Kind::Record(of)) => {
            let fields = of.fields.iter();
            let fields = items(fields.map(|of| named_json(&of.name, of.r#type.as_ref())));
            ("record", present([("fields", fields)]))
        }
        Some(Kind::Union(of)) => {
            let options = items(of.options.iter().map(type_json));
            ("union", present([("options", options)]))
        }
        Some(Kind::Ref(name)) => ("ref", name.as_str().into()),
    };
    present([(name, Some(value))])
}

fn named_json(name: &str, of: Option<&Type>) -> Value {
    present([("name", Some(name.into())), ("type", of.map(type_json))])
}

fn sizes(min: u32, max: Option<u32>) -> [(&'static str, Option<Value>); 2] {
    let min = (min > 0).then(|| min.into());
    [("min_length", min), ("max_length", max.map(Value::from))]
}

fn items(values: impl Iterator<Item = Value>) -> Option<Value> {
    let values: Vec<_> = values.collect();
    (!values.is_empty()).then(|| values.into())
}

fn present<const N: usize>(fields: [(&str, Option<Value>); N]) -> Value {
    let fields = fields.into_iter();
    let fields = fields.filter_map(|(name, value)| Some((name.to_string(), value?)));
    Value::Object(fields.collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::mz_workflows::host::BuildResult;

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn tool(name: &str) -> Tool {
        Tool {
            name: name.into(),
            description: "Do it.".into(),
            parameters_json_schema: r#"{"type":"object"}"#.into(),
            ..Default::default()
        }
    }

    /// A view, an action, a workflow that runs a loop, and one of everything else.
    fn example() -> Expansion {
        let order = schema(record(vec![("id", text())]));
        let run = Grants {
            calls: names(&["climb"]),
            ..Default::default()
        };
        let application = pb::Application {
            version: 1,
            build: "test".into(),
            views: vec![pb::View {
                name: "app.orders".into(),
                key_column: "id".into(),
                row: Some(order.clone()),
                ..Default::default()
            }],
            functions: vec![function(
                "top".into(),
                workflow("app.orders".into()),
                schema(integer()),
                run,
            )],
            actions: vec![pb::Action {
                name: "charge".into(),
                target: Some(schema(text())),
                identity: Some(pb::Identity::default()),
                kind: Some(action::Kind::Provider(pb::Provider {
                    receipt: Some(schema(text())),
                    timeout_ms: 1,
                    compensate: true,
                    ..Default::default()
                })),
            }],
            ..Default::default()
        };
        Expansion {
            application: Some(application),
            models: vec![Model {
                name: "model".into(),
                version: "1".into(),
                ..Default::default()
            }],
            loops: vec![Loop {
                name: "climb".into(),
                state: Some(schema(integer())),
                inputs: Some(schema(text())),
                grants: None,
            }],
            sagas: vec![Saga {
                name: "sell".into(),
                over: "app.orders".into(),
                value: Some(schema(text())),
                actions: names(&["charge"]),
            }],
            agents: vec![Agent {
                name: "buyer".into(),
                subject: Some(Subject::Case(order.clone())),
                model: "model".into(),
                output: Some(order),
                output_json_schema: r#"{"type":"object"}"#.into(),
                tools: vec![tool("look")],
                ..Default::default()
            }],
        }
    }

    fn expanded(edit: impl FnOnce(&mut Expansion)) -> BuildResult {
        let mut request = example();
        edit(&mut request);
        BuildResult::decode(expand(&request.encode_to_vec()).as_slice()).unwrap()
    }

    fn artifact(edit: impl FnOnce(&mut Expansion)) -> pb::Application {
        let built = expanded(edit);
        assert_eq!(built.error, "");
        pb::Application::decode(built.artifact.as_slice()).unwrap()
    }

    fn find<'a>(app: &'a pb::Application, name: &str) -> &'a pb::Function {
        app.functions.iter().find(|of| of.name == name).unwrap()
    }

    #[track_caller]
    fn rejects(edit: impl FnOnce(&mut Expansion), expected: &str) {
        let error = expanded(edit).error;
        assert!(error.contains(expected), "{error:?} lacks {expected:?}");
    }

    #[test]
    fn each_description_becomes_its_functions() {
        let app = artifact(|_| {});
        let found: Vec<_> = app.functions.iter().map(|of| of.name.as_str()).collect();
        let expected = [
            "buyer",
            "buyer$turn",
            "buyer$turn$range",
            "climb",
            "climb$range",
            "sell",
            "top",
        ];
        assert_eq!(found, expected);
        assert_eq!(find(&app, "top").calls, ["climb", "climb$range"]);
        assert_eq!(find(&app, "climb$range").calls, ["climb", "climb$range"]);
        assert_eq!(find(&app, "sell").commit, ["charge", "charge$compensate"]);
        assert_eq!(find(&app, "buyer$turn").observes, ["model"]);
        assert_eq!(app.observables[0].timeout_ms, MODEL_TIMEOUT_MS);
    }

    #[test]
    fn a_tool_that_runs_a_loop_gets_its_ranges() {
        let app = artifact(|request| {
            request.agents[0].tools[0].grants = Some(Grants {
                calls: names(&["climb"]),
                ..Default::default()
            });
        });
        let turn = find(&app, "buyer$turn");
        assert_eq!(turn.calls, ["climb", "climb$range"]);
        let settings: Value = serde_json::from_str(&turn.settings).unwrap();
        assert_eq!(
            settings["body"][5]["look"]["calls"],
            json!(["climb", "climb$range"])
        );
    }

    #[test]
    fn the_spelling_of_a_loop_does_not_change_the_artifact() {
        let fields = || vec![("a", integer()), ("b", text())];
        let direct = expanded(|request| request.loops[0].state = Some(schema(record(fields()))));
        let named = expanded(|request| {
            let backwards = record(fields().into_iter().rev().collect());
            request.loops[0].state = Some(Schema {
                root: Some(named("State")),
                definitions: vec![Definition {
                    name: "State".into(),
                    r#type: Some(backwards),
                }],
            });
        });
        assert_eq!(direct.error, "");
        assert_eq!(direct, named);
    }

    #[test]
    fn a_definition_can_have_any_name() {
        // A recursive definition keeps its name, also one that the core uses for something else.
        let app = artifact(|request| {
            let tree = Schema {
                root: Some(named("Blocked")),
                definitions: vec![Definition {
                    name: "Blocked".into(),
                    r#type: Some(list(named("Blocked"))),
                }],
            };
            request.sagas[0].value = Some(tree.clone());
            request.agents[0].output = Some(tree);
        });
        for name in ["sell", "buyer"] {
            let result = find(&app, name).result.as_ref().unwrap();
            assert_eq!(result.definitions.len(), 1);
        }
    }

    #[test]
    fn sagas_share_an_inverse() {
        let app = artifact(|request| {
            let mut second = request.sagas[0].clone();
            second.name = "resell".into();
            request.sagas.push(second);
            let given = request.application.as_mut().unwrap();
            given.actions.push(inverse("charge"));
        });
        assert_eq!(app.actions.len(), 2);
        rejects(
            |request| {
                let given = request.application.as_mut().unwrap();
                let mut other = given.actions[0].clone();
                other.name = "charge$compensate".into();
                given.actions.push(other);
            },
            "duplicate actions: charge$compensate",
        );
    }

    #[test]
    fn generated_names_can_collide() {
        for name in ["climb", "climb$range", "sell", "buyer$turn"] {
            rejects(
                |request| {
                    request.application.as_mut().unwrap().functions[0].name = name.into();
                },
                &format!("duplicate functions: {name}"),
            );
        }
    }

    #[test]
    fn a_tool_lists_what_it_does() {
        let grants = |calls: &[&str], commit: &[&str]| {
            Some(Grants {
                calls: names(calls),
                commit: names(commit),
                ..Default::default()
            })
        };
        // Another tool of the agent has the action, so the function of the step covers it.
        rejects(
            |request| {
                request.loops[0].grants = grants(&[], &["charge"]);
                request.application.as_mut().unwrap().functions[0].commit = names(&["charge"]);
                request.agents[0].tools[0].grants = grants(&["climb"], &[]);
                let mut other = tool("pay");
                other.grants = grants(&[], &["charge"]);
                request.agents[0].tools.push(other);
            },
            "agent buyer: tool look: list charge, which climb uses",
        );
        rejects(
            |request| request.agents[0].tools[0].grants = grants(&[], &["charge$compensate"]),
            "only a saga can use charge$compensate",
        );
        rejects(
            |request| {
                request.agents[0].tools[0].grants = grants(&[], &["charge"]);
                request.agents[0].tools[0].proposes = "charge".into();
            },
            "cannot do anything else",
        );
        rejects(
            |request| request.agents[0].tools[0].proposes = "refund".into(),
            "unknown action: refund",
        );
    }

    #[test]
    fn mistakes_name_their_declaration() {
        rejects(
            |request| request.loops[0].state = None,
            "loop climb: state: a type needs a kind",
        );
        rejects(
            |request| request.sagas[0].value = None,
            "saga sell: value: a schema is required",
        );
        rejects(
            |request| request.agents[0].model = "other".into(),
            "agent buyer: unknown model: other",
        );
        rejects(
            |request| request.agents[0].subject = None,
            "a view or a case",
        );
        rejects(
            |request| request.agents[0].commit = names(&["charge"]),
            "on the workflow that runs it",
        );
        rejects(
            |request| request.agents[0].tools.push(tool("look")),
            "tool look: tool names must be unique",
        );
        rejects(
            |request| request.agents[0].output_json_schema = "[]".into(),
            "output schema: expected a JSON object",
        );
        rejects(
            |request| {
                request.agents[0].limits = Some(Limits {
                    turns: Some(0),
                    ..Default::default()
                });
            },
            "the limit for turns is at least 1",
        );
    }

    #[test]
    fn unknown_fields_are_errors() {
        let mut raw = example().encode_to_vec();
        raw.extend([0x7a, 0]);
        let built = BuildResult::decode(expand(&raw).as_slice()).unwrap();
        assert!(built.error.contains("unknown fields"));
        let empty = BuildResult::decode(expand(&[]).as_slice()).unwrap();
        assert_eq!(empty.error, "an application is required");
    }
}
