//! Turns the declarations of a host into an artifact.
//!
//! Hosts describe the same application differently. One lists its functions in the order of the
//! source and spells out every record, another sorts them and refers to records by name. The
//! artifact has one spelling for both, so its fingerprint depends only on what was declared:
//!
//! - Lists that stand for sets are sorted. The items of a tuple, the options of a union and the
//!   fields of an identity keep their order, because the order has a meaning.
//! - Settings are canonical JSON.
//! - A reference to a definition is replaced by the type it names. Only a definition that contains
//!   itself keeps its name, because it has no finite spelling without one.
//!
//! The artifact of an artifact is the same artifact.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet},
    format,
    string::{String, ToString},
    vec::Vec,
};

use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    proto::{
        mz_workflows::host::BuildResult,
        mz_workflows_contracts::{
            self as pb, Definition, Schema, Type, action, function, r#type::Kind,
        },
    },
    validation, values,
};

/// The definitions of one schema. Checks follow chains of references recursively, so this also
/// bounds their stack.
const MAX_DEFINITIONS: usize = 256;

/// How deeply messages nest in an artifact. Protobuf decoders stop at 100.
const MAX_DEPTH: usize = 96;

/// The deepest place of a root type is `Application.functions.compute.args.root`, and that of a
/// definition has one more message in between.
const ROOT_DEPTH: usize = 4;
const DEFINITION_DEPTH: usize = ROOT_DEPTH + 1;

/// How many bytes all copies of definitions can add to one application. Definitions that each
/// mention the next one twice would otherwise double its size with every step.
const MAX_EXPANSION: usize = 4 << 20;

/// What a copy costs besides its encoded bytes, so that empty types are not free.
const COPY_COST: usize = 16;

/// Build a serialized `Application` into a serialized `BuildResult`.
///
/// The result has either an artifact and its fingerprint or an error.
pub fn build(declarations: &[u8]) -> Vec<u8> {
    finish(decode(declarations))
}

pub(crate) fn finish(app: Result<pb::Application, String>) -> Vec<u8> {
    let result = match app.and_then(artifact) {
        Ok(artifact) => BuildResult {
            fingerprint: format!("{:x}", Sha256::digest(&artifact)),
            artifact,
            error: String::new(),
        },
        Err(error) => BuildResult {
            error,
            ..Default::default()
        },
    };
    result.encode_to_vec()
}

fn decode(declarations: &[u8]) -> Result<pb::Application, String> {
    let app = pb::Application::decode(declarations)
        .map_err(|_| "the declarations are not an application".to_string())?;
    // Decoding drops unknown fields, which could change what the application means.
    if app.encode_to_vec() != declarations {
        return Err("the declarations have unknown fields or a noncanonical encoding".to_string());
    }
    Ok(app)
}

fn artifact(mut app: pb::Application) -> Result<Vec<u8>, String> {
    sort_declarations(&mut app)?;
    each_schema(&mut app, &mut sort_schema)?;
    // Inlining relies on unique definitions and known references.
    validation::validate(&app)?;

    let mut budget = MAX_EXPANSION;
    each_schema(&mut app, &mut |schema| inline(schema, &mut budget))?;
    validation::validate(&app)?;
    Ok(app.encode_to_vec())
}

/// Sort every set outside the schemas, and give settings their canonical text.
fn sort_declarations(app: &mut pb::Application) -> Result<(), String> {
    sort("views", &mut app.views, |view| &view.name)?;
    sort("functions", &mut app.functions, |function| &function.name)?;
    sort("actions", &mut app.actions, |action| &action.name)?;
    sort("observables", &mut app.observables, |observable| {
        &observable.name
    })?;
    sort("pools", &mut app.pools, |pool| &pool.name)?;
    sort("counters", &mut app.counters, |counter| &counter.name)?;

    for view in &mut app.views {
        sort_names("live fields", &mut view.live_fields)
            .map_err(|error| within("view", &view.name, error))?;
    }
    for function in &mut app.functions {
        sort_function(function).map_err(|error| within("function", &function.name, error))?;
    }
    Ok(())
}

fn sort_function(function: &mut pb::Function) -> Result<(), String> {
    sort_names("views", &mut function.views)?;
    sort_names("outputs", &mut function.outputs)?;
    sort_names("calls", &mut function.calls)?;
    sort_names("observables", &mut function.observes)?;
    sort_names("maintained actions", &mut function.maintain)?;
    sort_names("committed actions", &mut function.commit)?;
    // Empty means that there are none.
    if !function.settings.is_empty() {
        function.settings = values::canonical(&function.settings)?;
    }
    Ok(())
}

/// Loop settings embed a schema as JSON, so normalize it before rendering the settings.
pub(crate) fn normalized(of: Option<Schema>) -> Result<Schema, String> {
    let mut schema = of.unwrap_or_default();
    sort_schema(&mut schema)?;
    values::check_schema(&schema)?;
    let mut budget = MAX_EXPANSION;
    inline(&mut schema, &mut budget)?;
    values::check_schema(&schema)?;
    Ok(schema)
}

pub(crate) fn sort_schema(schema: &mut Schema) -> Result<(), String> {
    if schema.definitions.len() > MAX_DEFINITIONS {
        return Err(format!(
            "a schema has at most {MAX_DEFINITIONS} definitions"
        ));
    }
    sort("definitions", &mut schema.definitions, |definition| {
        &definition.name
    })?;
    let definitions = schema.definitions.iter_mut();
    let types = definitions.filter_map(|definition| definition.r#type.as_mut());
    for of in schema.root.iter_mut().chain(types) {
        sort_type(of)?;
    }
    Ok(())
}

/// The decoder limits the nesting of its input, and so this recursion.
fn sort_type(of: &mut Type) -> Result<(), String> {
    match &mut of.kind {
        Some(Kind::Record(record)) => sort("fields", &mut record.fields, |field| &field.name)?,
        Some(Kind::Literal(literal)) => sort_names("literal values", &mut literal.values)?,
        _ => {}
    }
    for (part, _) in parts(of) {
        sort_type(part)?;
    }
    Ok(())
}

fn sort_names(what: &str, names: &mut [String]) -> Result<(), String> {
    sort(what, names, |name| name)
}

/// Sort by code point, which is the order of the bytes. A set names nothing twice.
fn sort<T>(what: &str, items: &mut [T], name: fn(&T) -> &String) -> Result<(), String> {
    items.sort_unstable_by(|a, b| name(a).cmp(name(b)));
    for (a, b) in items.iter().zip(items.iter().skip(1)) {
        if name(a) == name(b) {
            return Err(format!("duplicate {what}: {}", name(a)));
        }
    }
    Ok(())
}

fn within(kind: &str, name: &str, error: String) -> String {
    format!("{kind} {name}: {error}")
}

/// Apply a change to every schema, and say which declaration an error belongs to.
fn each_schema(
    app: &mut pb::Application,
    change: &mut dyn FnMut(&mut Schema) -> Result<(), String>,
) -> Result<(), String> {
    let mut apply = |kind: &str, name: &str, schemas: [Option<&mut Schema>; 2]| {
        schemas
            .into_iter()
            .flatten()
            .try_for_each(&mut *change)
            .map_err(|error| within(kind, name, error))
    };
    for view in &mut app.views {
        apply("view", &view.name, [view.row.as_mut(), None])?;
    }
    for function in &mut app.functions {
        let args = match &mut function.kind {
            Some(function::Kind::Compute(compute)) => compute.args.as_mut(),
            _ => None,
        };
        apply("function", &function.name, [args, function.result.as_mut()])?;
    }
    for action in &mut app.actions {
        let receipt = match &mut action.kind {
            Some(action::Kind::Provider(provider)) => provider.receipt.as_mut(),
            _ => None,
        };
        apply("action", &action.name, [action.target.as_mut(), receipt])?;
    }
    for observable in &mut app.observables {
        let schemas = [observable.args.as_mut(), observable.result.as_mut()];
        apply("observable", &observable.name, schemas)?;
    }
    Ok(())
}

/// The types directly inside a type, and how many messages deeper each one is.
fn parts(of: &mut Type) -> Vec<(&mut Type, usize)> {
    fn boxed(of: &mut Option<Box<Type>>) -> Option<(&mut Type, usize)> {
        of.as_deref_mut().map(|of| (of, 2))
    }
    match &mut of.kind {
        Some(Kind::List(list)) => boxed(&mut list.item).into_iter().collect(),
        Some(Kind::Map(map)) => boxed(&mut map.key)
            .into_iter()
            .chain(boxed(&mut map.value))
            .collect(),
        Some(Kind::Tuple(tuple)) => tuple.items.iter_mut().map(|of| (of, 2)).collect(),
        Some(Kind::Union(union)) => union.options.iter_mut().map(|of| (of, 2)).collect(),
        Some(Kind::Record(record)) => record
            .fields
            .iter_mut()
            .filter_map(|field| field.r#type.as_mut())
            .map(|of| (of, 3))
            .collect(),
        Some(
            Kind::Scalar(_) | Kind::Integer(_) | Kind::Text(_) | Kind::Literal(_) | Kind::Ref(_),
        )
        | None => Vec::new(),
    }
}

/// Replace every reference that has a finite expansion, and drop the definitions nothing needs.
///
/// For example, `Order` and `Tree` below become a record that contains the fields of the order and
/// a reference to `Tree`. `Tree` stays a definition, with its own references to `Order` replaced.
///
/// ```text
/// root  = {order: Order, tree: Tree}
/// Order = {id: text}
/// Tree  = {order: Order, children: [Tree]}
/// ```
fn inline(schema: &mut Schema, budget: &mut usize) -> Result<(), String> {
    let mut uses = BTreeMap::new();
    let mut finite = BTreeMap::new();
    for definition in core::mem::take(&mut schema.definitions) {
        let mut of = definition.r#type.unwrap_or_default();
        uses.insert(definition.name.clone(), references(&mut of));
        finite.insert(definition.name, of);
    }

    let needed = match &mut schema.root {
        Some(root) => reachable(&references(root), &uses),
        None => BTreeSet::new(),
    };
    let mut recursive = Vec::new();
    for (name, used) in &uses {
        if reachable(used, &uses).contains(name)
            && let Some(of) = finite.remove(name)
            && needed.contains(name)
        {
            recursive.push((name.clone(), of));
        }
    }

    if let Some(root) = &mut schema.root {
        expand(root, ROOT_DEPTH, &finite, budget)?;
    }
    // The map gave the names in order.
    for (name, mut of) in recursive {
        expand(&mut of, DEFINITION_DEPTH, &finite, budget)?;
        schema.definitions.push(Definition {
            name,
            r#type: Some(of),
        });
    }
    Ok(())
}

/// The definitions that a type mentions itself.
fn references(of: &mut Type) -> BTreeSet<String> {
    fn collect(of: &mut Type, found: &mut BTreeSet<String>) {
        if let Some(Kind::Ref(name)) = &of.kind {
            found.insert(name.clone());
        }
        for (part, _) in parts(of) {
            collect(part, found);
        }
    }
    let mut found = BTreeSet::new();
    collect(of, &mut found);
    found
}

/// These definitions and all that they mention, through any number of others.
fn reachable(
    from: &BTreeSet<String>,
    uses: &BTreeMap<String, BTreeSet<String>>,
) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut pending: Vec<_> = from.iter().collect();
    while let Some(name) = pending.pop() {
        if found.insert(name.clone()) {
            pending.extend(uses.get(name).into_iter().flatten());
        }
    }
    found
}

/// Replace the references to finite definitions, also inside the copies.
///
/// A finite definition never leads back to itself, so this ends. The budget covers the work before
/// it is done. A reference counts as a level, which bounds the recursion for definitions that only
/// name each other.
fn expand(
    of: &mut Type,
    depth: usize,
    finite: &BTreeMap<String, Type>,
    budget: &mut usize,
) -> Result<(), String> {
    // What a type holds, such as its bounds, is one more message.
    if depth >= MAX_DEPTH {
        return Err("a type nests too deeply".to_string());
    }
    if let Some(Kind::Ref(name)) = &of.kind {
        let Some(definition) = finite.get(name) else {
            return Ok(());
        };
        *budget = budget
            .checked_sub(definition.encoded_len().saturating_add(COPY_COST))
            .ok_or("the definitions of the application expand to too many types")?;
        *of = definition.clone();
        return expand(of, depth + 1, finite, budget);
    }
    for (part, levels) in parts(of) {
        expand(part, depth + levels, finite, budget)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;
    use crate::application::Application;

    fn of(kind: Kind) -> Type {
        Type { kind: Some(kind) }
    }

    fn text() -> Type {
        of(Kind::Text(pb::Text::default()))
    }

    fn integer() -> Type {
        of(Kind::Integer(pb::Integer::default()))
    }

    fn named(name: &str) -> Type {
        of(Kind::Ref(name.into()))
    }

    fn list(item: Type) -> Type {
        of(Kind::List(Box::new(pb::List {
            item: Some(Box::new(item)),
            ..Default::default()
        })))
    }

    fn tuple(items: Vec<Type>) -> Type {
        of(Kind::Tuple(pb::Tuple { items }))
    }

    fn union(options: Vec<Type>) -> Type {
        of(Kind::Union(pb::Union { options }))
    }

    fn record(fields: Vec<(&str, Type)>) -> Type {
        let fields = fields.into_iter().map(|(name, of)| pb::Field {
            name: name.into(),
            r#type: Some(of),
        });
        of(Kind::Record(pb::Record {
            fields: fields.collect(),
        }))
    }

    fn schema(root: Type, definitions: Vec<(&str, Type)>) -> Schema {
        let definitions = definitions.into_iter().map(|(name, of)| Definition {
            name: name.into(),
            r#type: Some(of),
        });
        Schema {
            root: Some(root),
            definitions: definitions.collect(),
        }
    }

    fn compute(name: &str, args: Schema) -> pb::Function {
        pb::Function {
            name: name.into(),
            kind: Some(function::Kind::Compute(pb::Compute { args: Some(args) })),
            result: Some(schema(integer(), vec![])),
            ..Default::default()
        }
    }

    fn app(functions: Vec<pb::Function>) -> pb::Application {
        pb::Application {
            version: 1,
            build: "test".into(),
            functions,
            ..Default::default()
        }
    }

    fn built(app: &pb::Application) -> BuildResult {
        BuildResult::decode(build(&app.encode_to_vec()).as_slice()).unwrap()
    }

    fn artifact_of(app: &pb::Application) -> pb::Application {
        let result = built(app);
        assert_eq!(result.error, "");
        pb::Application::decode(result.artifact.as_slice()).unwrap()
    }

    fn error_of(app: &pb::Application) -> String {
        let result = built(app);
        assert!(result.artifact.is_empty() && result.fingerprint.is_empty());
        assert!(!result.error.is_empty());
        result.error
    }

    fn args_of(app: &pb::Application) -> &Schema {
        match &app.functions[0].kind {
            Some(function::Kind::Compute(compute)) => compute.args.as_ref().unwrap(),
            _ => panic!("expected a compute"),
        }
    }

    #[test]
    fn spelling_does_not_change_the_artifact() {
        let workflow = |calls: [&str; 2]| pb::Function {
            name: "fulfil".into(),
            kind: Some(function::Kind::Workflow(pb::Workflow {
                over: "app.orders".into(),
            })),
            result: Some(schema(integer(), vec![])),
            calls: calls.map(String::from).into(),
            ..Default::default()
        };
        let view = pb::View {
            name: "app.orders".into(),
            key_column: "id".into(),
            row: Some(schema(
                record(vec![("units", integer()), ("id", text())]),
                vec![],
            )),
            ..Default::default()
        };

        let mut inline = app(vec![
            workflow(["ship", "quote"]),
            compute(
                "ship",
                schema(
                    tuple(vec![record(vec![("units", integer()), ("id", text())])]),
                    vec![],
                ),
            ),
            compute("quote", schema(tuple(vec![text()]), vec![])),
        ]);
        inline.views = vec![view.clone()];
        let mut referring = app(vec![
            compute(
                "quote",
                schema(tuple(vec![named("Id")]), vec![("Id", text())]),
            ),
            compute(
                "ship",
                schema(
                    tuple(vec![named("Order")]),
                    vec![
                        (
                            "Order",
                            record(vec![("id", named("Id")), ("units", integer())]),
                        ),
                        ("Id", text()),
                    ],
                ),
            ),
            workflow(["quote", "ship"]),
        ]);
        referring.views = vec![view];

        let result = built(&inline);
        assert_eq!(result.error, "");
        assert_eq!(result, built(&referring));
        // A session opens the artifact under the same fingerprint, and building again keeps it.
        let opened = Application::open(&result.artifact).unwrap();
        assert_eq!(opened.fingerprint, result.fingerprint);
        assert_eq!(result.encode_to_vec(), build(&result.artifact));
    }

    #[test]
    fn meaningful_orders_stay() {
        let args = schema(tuple(vec![union(vec![text(), integer()]), text()]), vec![]);
        let mut declared = app(vec![compute("quote", args.clone())]);
        declared.actions = vec![pb::Action {
            name: "book".into(),
            target: Some(schema(
                record(vec![("region", text()), ("id", text())]),
                vec![],
            )),
            identity: Some(pb::Identity {
                fields: vec!["region".into(), "id".into()],
            }),
            kind: Some(action::Kind::Provider(pb::Provider {
                receipt: Some(schema(text(), vec![])),
                timeout_ms: 1,
                ..Default::default()
            })),
        }];

        let found = artifact_of(&declared);
        assert_eq!(args_of(&found), &args);
        assert_eq!(found.actions[0].identity, declared.actions[0].identity);
    }

    #[test]
    fn only_needed_recursive_definitions_stay() {
        let declared = schema(
            tuple(vec![named("Order"), named("Tree")]),
            vec![
                (
                    "Tree",
                    record(vec![
                        ("order", named("Order")),
                        ("children", list(named("Branch"))),
                    ]),
                ),
                ("Branch", record(vec![("tree", named("Tree"))])),
                ("Order", record(vec![("id", text())])),
                ("Unused", list(named("Unused"))),
            ],
        );
        let order = || record(vec![("id", text())]);
        let expected = schema(
            tuple(vec![order(), named("Tree")]),
            vec![
                ("Branch", record(vec![("tree", named("Tree"))])),
                (
                    "Tree",
                    record(vec![
                        ("children", list(named("Branch"))),
                        ("order", order()),
                    ]),
                ),
            ],
        );
        let found = artifact_of(&app(vec![compute("quote", declared)]));
        assert_eq!(args_of(&found), &expected);
    }

    /// Each definition holds the next one, and the last is text.
    fn chain(length: usize, hold: fn(Type) -> Type) -> pb::Application {
        let names: Vec<_> = (0..=length).map(|i| format!("T{i:03}")).collect();
        let mut definitions: Vec<_> = (0..length)
            .map(|i| (names[i].as_str(), hold(named(&names[i + 1]))))
            .collect();
        definitions.push((&names[length], text()));
        app(vec![compute(
            "quote",
            schema(tuple(vec![named(&names[0])]), definitions),
        )])
    }

    #[test]
    fn expansion_is_bounded() {
        let twice = |of: Type| tuple(vec![of.clone(), of]);
        artifact_of(&chain(5, twice));
        assert!(error_of(&chain(20, twice)).contains("expand to too many types"));

        artifact_of(&chain(10, list));
        assert!(error_of(&chain(60, list)).contains("nests too deeply"));
        error_of(&chain(200, |of| of));
        assert!(error_of(&chain(MAX_DEFINITIONS, list)).contains("at most 256 definitions"));
    }

    #[test]
    fn settings_are_canonical() {
        let mut function = compute("quote", schema(tuple(vec![]), vec![]));
        function.settings = r#"{ "b": 1, "a": [2, 1] }"#.into();
        let found = artifact_of(&app(vec![function.clone()]));
        assert_eq!(found.functions[0].settings, r#"{"a":[2,1],"b":1}"#);

        function.settings = "{".into();
        assert!(error_of(&app(vec![function])).starts_with("function quote: "));
    }

    #[test]
    fn malformed_input_is_an_error() {
        let valid = app(vec![compute("quote", schema(tuple(vec![]), vec![]))]).encode_to_vec();
        let error = |suffix: &[u8]| {
            let raw = [valid.as_slice(), suffix].concat();
            BuildResult::decode(build(&raw).as_slice()).unwrap().error
        };
        assert_eq!(error(&[]), "");
        assert_eq!(error(&[0xff]), "the declarations are not an application");
        let noncanonical = "the declarations have unknown fields or a noncanonical encoding";
        // An unknown field 15, and the version a second time.
        assert_eq!(error(&[0x78, 1]), noncanonical);
        assert_eq!(error(&[0x08, 1]), noncanonical);
    }

    #[test]
    fn duplicates_and_unknown_references_are_errors() {
        let empty = || schema(tuple(vec![]), vec![]);
        let twice = app(vec![compute("quote", empty()), compute("quote", empty())]);
        assert_eq!(error_of(&twice), "duplicate functions: quote");

        let mut caller = compute("ship", empty());
        caller.calls = vec!["quote".into(), "quote".into()];
        assert_eq!(
            error_of(&app(vec![caller.clone(), compute("quote", empty())])),
            "function ship: duplicate calls: quote"
        );
        caller.calls = vec!["missing".into()];
        error_of(&app(vec![caller]));

        let args = |root, definitions| app(vec![compute("quote", schema(root, definitions))]);
        assert_eq!(
            error_of(&args(
                tuple(vec![]),
                vec![("Id", text()), ("Id", integer())]
            )),
            "function quote: duplicate definitions: Id"
        );
        assert_eq!(
            error_of(&args(
                tuple(vec![record(vec![("id", text()), ("id", text())])]),
                vec![]
            )),
            "function quote: duplicate fields: id"
        );
        error_of(&args(tuple(vec![named("Missing")]), vec![]));
        // Nothing lies between the reference and itself, so it has no values.
        error_of(&args(
            tuple(vec![named("Loop")]),
            vec![("Loop", named("Loop"))],
        ));
    }
}
