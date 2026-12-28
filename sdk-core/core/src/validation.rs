//! Check what each declaration of an application says and names, and what each function can depend on
//! through the functions it calls.
//!
//! The runtime makes the same checks in `mz_workflows_contracts.application` before it installs an
//! artifact. A host learns about an invalid declaration here, before it has an artifact.

use alloc::{
    collections::{BTreeMap, BTreeSet},
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};

use crate::{
    application::MAX_NUMBER,
    proto::mz_workflows_contracts::{
        self as pb, action::Kind as ActionKind, function::Kind as FunctionKind, live_supply::Limit,
        pool::Supply, r#type::Kind as TypeKind,
    },
    values,
};

const VERSION: u32 = 1;

type Result<T = ()> = core::result::Result<T, String>;

pub fn validate(app: &pb::Application) -> Result {
    if app.version != VERSION {
        return Err(format!("unsupported contract version: {}", app.version));
    }
    require(!app.build.is_empty(), "a build is required")?;
    let names = Names::of(app);
    each("view", &app.views, |view| &view.name, check_view)?;
    each(
        "observable",
        &app.observables,
        |o| &o.name,
        check_observable,
    )?;
    each(
        "action",
        &app.actions,
        |action| &action.name,
        |action| check_action(action, &names),
    )?;
    each(
        "pool",
        &app.pools,
        |pool| &pool.name,
        |pool| check_pool(pool, &names),
    )?;
    each(
        "counter",
        &app.counters,
        |counter| &counter.name,
        |counter| check_number(counter.window_ms, 0),
    )?;
    each(
        "function",
        &app.functions,
        |function| &function.name,
        |function| check_function(function, &names),
    )?;

    let pools: BTreeSet<_> = app.pools.iter().map(|pool| &pool.name).collect();
    if let Some(shared) = app.counters.iter().find(|c| pools.contains(&c.name)) {
        return Err(format!("both a pool and a counter: {}", shared.name));
    }
    let applied = app.actions.iter().filter_map(|action| match &action.kind {
        Some(ActionKind::Allocation(allocation)) => Some(allocation.applied_by.as_str()),
        _ => None,
    });
    require(
        distinct(applied.filter(|name| !name.is_empty())),
        "a provider can apply only one allocation",
    )?;
    let reversed = app.actions.iter().filter_map(|action| match &action.kind {
        Some(ActionKind::Inverse(inverse)) => Some(inverse.action.as_str()),
        _ => None,
    });
    require(distinct(reversed), "an action can have only one inverse")?;
    app.functions
        .iter()
        .try_for_each(|root| check_dependencies(root, &names))
}

/// The declarations that others refer to, by name.
struct Names<'a> {
    views: BTreeMap<&'a str, &'a pb::View>,
    functions: BTreeMap<&'a str, &'a pb::Function>,
    actions: BTreeMap<&'a str, &'a pb::Action>,
    observables: BTreeMap<&'a str, &'a pb::Observable>,
}

impl<'a> Names<'a> {
    fn of(app: &'a pb::Application) -> Self {
        Self {
            views: app.views.iter().map(|v| (v.name.as_str(), v)).collect(),
            functions: app.functions.iter().map(|f| (f.name.as_str(), f)).collect(),
            actions: app.actions.iter().map(|a| (a.name.as_str(), a)).collect(),
            observables: app
                .observables
                .iter()
                .map(|o| (o.name.as_str(), o))
                .collect(),
        }
    }

    fn action_kind(&self, name: &str) -> Option<&'a ActionKind> {
        self.actions.get(name)?.kind.as_ref()
    }

    fn function_kind(&self, name: &str) -> Option<&'a FunctionKind> {
        self.functions.get(name)?.kind.as_ref()
    }

    fn is_compute(&self, name: &str) -> bool {
        matches!(self.function_kind(name), Some(FunctionKind::Compute(_)))
    }

    fn is_decision(&self, name: &str) -> bool {
        matches!(self.function_kind(name), Some(FunctionKind::Decision(_)))
    }

    /// The engine carries out an allocation itself, and so its inverse.
    fn is_local(&self, name: &str) -> bool {
        let kind = match self.action_kind(name) {
            Some(ActionKind::Inverse(inverse)) => self.action_kind(&inverse.action),
            kind => kind,
        };
        matches!(kind, Some(ActionKind::Allocation(_)))
    }
}

/// Check a list of declarations. An error says which one it is about.
fn each<'a, T>(
    kind: &str,
    items: &'a [T],
    name: impl Fn(&'a T) -> &'a String,
    check: impl Fn(&'a T) -> Result,
) -> Result {
    let names: Vec<_> = items.iter().map(&name).collect();
    check_ordered(&format!("{kind} names"), &names)?;
    for item in items {
        let name = name(item);
        require(is_name(name), "invalid name")
            .and_then(|()| check(item))
            .map_err(|error| format!("{kind} {name}: {error}"))?;
    }
    Ok(())
}

fn require(ok: bool, error: &str) -> Result {
    if ok { Ok(()) } else { Err(error.to_string()) }
}

/// The engine joins names and keys with these characters.
fn is_name(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('@') && !name.contains(['/', ':', '\0'])
}

fn is_relation(name: &str) -> bool {
    name.split_once('.').is_some_and(|(schema, relation)| {
        !schema.is_empty()
            && !relation.is_empty()
            && !relation.contains('.')
            && !name.contains('\0')
    })
}

fn distinct<'a>(mut names: impl Iterator<Item = &'a str>) -> bool {
    let mut seen = BTreeSet::new();
    names.all(|name| seen.insert(name))
}

/// Strings compare by code point, as they do in the runtime.
fn check_ordered(what: &str, names: &[impl AsRef<str>]) -> Result {
    let sorted = names.is_sorted_by(|a, b| a.as_ref() < b.as_ref());
    if !sorted || names.iter().any(|name| name.as_ref().is_empty()) {
        return Err(format!("{what} must be nonempty, unique and sorted"));
    }
    Ok(())
}

fn check_known(what: &str, used: &[impl AsRef<str>], known: impl Fn(&str) -> bool) -> Result {
    check_ordered(what, used)?;
    match used.iter().map(AsRef::as_ref).find(|name| !known(name)) {
        Some(name) => Err(format!("unknown {what}: {name}")),
        None => Ok(()),
    }
}

fn check_number(value: i64, minimum: i64) -> Result {
    if !(minimum..=MAX_NUMBER).contains(&value) {
        return Err(format!("expected a whole number from {minimum} to 10**15"));
    }
    Ok(())
}

/// Absent settings are valid. A declaration that needs them checks that itself.
fn check_rules(rules: Option<&pb::RuleSettings>) -> Result {
    let Some(rules) = rules else { return Ok(()) };
    check_number(rules.defer_ms, 0)?;
    check_number(rules.reserve_after_ms.unwrap_or(0), 0)
}

fn check_call_rules(rules: Option<&pb::RuleSettings>) -> Result {
    require(
        !rules.is_some_and(|rules| rules.wait),
        "a provider call always waits",
    )?;
    check_rules(rules)
}

/// A schema has a root, so an absent one is as invalid as an empty one.
fn checked(schema: Option<&pb::Schema>) -> Result<&pb::Schema> {
    let schema = schema.ok_or("a type needs a kind")?;
    values::check_schema(schema)?;
    Ok(schema)
}

/// The one type behind references and unions, which must have the kind that `pick` accepts.
fn only<'a, T>(
    of: Option<&'a pb::Type>,
    schema: &'a pb::Schema,
    expected: &str,
    pick: impl FnOnce(&'a TypeKind) -> Option<T>,
) -> Result<T> {
    of.and_then(|of| values::only(of, schema).ok())
        .and_then(|of| of.kind.as_ref())
        .and_then(pick)
        .ok_or_else(|| format!("expected type {expected}"))
}

fn check_text(of: Option<&pb::Type>, schema: &pb::Schema) -> Result {
    only(of, schema, "text", |kind| {
        matches!(kind, TypeKind::Text(_)).then_some(())
    })
}

fn check_integer(of: Option<&pb::Type>, schema: &pb::Schema) -> Result {
    only(of, schema, "integer", |kind| {
        matches!(kind, TypeKind::Integer(_)).then_some(())
    })
}

fn list<'a>(of: Option<&'a pb::Type>, schema: &'a pb::Schema) -> Result<&'a pb::List> {
    only(of, schema, "list", |kind| match kind {
        TypeKind::List(list) => Some(&**list),
        _ => None,
    })
}

type Fields<'a> = BTreeMap<&'a str, Option<&'a pb::Type>>;

fn fields<'a>(of: Option<&'a pb::Type>, schema: &'a pb::Schema) -> Result<Fields<'a>> {
    let record = only(of, schema, "record", |kind| match kind {
        TypeKind::Record(record) => Some(record),
        _ => None,
    })?;
    let fields = record.fields.iter();
    Ok(fields
        .map(|field| (field.name.as_str(), field.r#type.as_ref()))
        .collect())
}

/// Whether the rows of a valid view have this field and it is always text.
pub fn has_text_field(view: &pb::View, name: &str) -> bool {
    view.row.as_ref().is_some_and(|row| {
        fields(row.root.as_ref(), row)
            .and_then(|fields| check_text(fields.get(name).copied().flatten(), row))
            .is_ok()
    })
}

/// Check the schema of arguments and return their types.
fn tuple(schema: Option<&pb::Schema>) -> Result<(&pb::Schema, &[pb::Type])> {
    let schema = checked(schema)?;
    let items = only(schema.root.as_ref(), schema, "tuple", |kind| match kind {
        TypeKind::Tuple(tuple) => Some(tuple.items.as_slice()),
        _ => None,
    })?;
    Ok((schema, items))
}

fn check_view(view: &pb::View) -> Result {
    require(
        is_relation(&view.name) && (view.readiness.is_empty() || is_relation(&view.readiness)),
        "use schema.relation",
    )?;
    require(!view.key_column.is_empty(), "a key column is required")?;
    let row = checked(view.row.as_ref())?;
    let fields = fields(row.root.as_ref(), row)?;
    require(!fields.is_empty(), "a row needs a field")?;
    check_known("live fields", &view.live_fields, |name| {
        fields.contains_key(name)
    })?;
    for name in &view.live_fields {
        // A live value is addressed as view.field/key.
        if name.contains(['.', '/', '\0']) {
            return Err(format!(
                "a live field cannot contain a dot, a slash or NUL: {name:?}"
            ));
        }
        check_integer(fields[name.as_str()], row)?;
    }
    Ok(())
}

fn check_observable(observable: &pb::Observable) -> Result {
    require(!observable.version.is_empty(), "a version is required")?;
    tuple(observable.args.as_ref())?;
    checked(observable.result.as_ref())?;
    check_number(observable.timeout_ms, 1)?;
    check_number(observable.ttl_ms, 0)?;
    check_call_rules(observable.rules.as_ref())
}

fn check_action(action: &pb::Action, names: &Names) -> Result {
    let target = checked(action.target.as_ref())?;
    let identity = action.identity.as_ref().ok_or("an identity is required")?;
    values::check_identity(identity, target)?;
    match action.kind.as_ref().ok_or("an action needs a kind")? {
        ActionKind::Provider(provider) => {
            checked(provider.receipt.as_ref())?;
            check_number(provider.timeout_ms, 1)?;
            check_number(provider.lookup_ms, 0)?;
            require(
                !provider.idempotent || provider.lookup_ms == 0,
                "an idempotent action is sent again, so it needs no lookup",
            )?;
            check_call_rules(provider.rules.as_ref())
        }
        ActionKind::Allocation(allocation) => {
            require(allocation.rules.is_some(), "an allocation needs rules")?;
            check_rules(allocation.rules.as_ref())?;
            if allocation.applied_by.is_empty() {
                return Ok(());
            }
            check_applied(
                action,
                names.actions.get(allocation.applied_by.as_str()).copied(),
            )
        }
        ActionKind::Inverse(inverse) => {
            let reversible = match names.action_kind(&inverse.action) {
                // A provider that applies an allocation uses it up, so nothing is left to return.
                Some(ActionKind::Allocation(allocation)) => allocation.applied_by.is_empty(),
                Some(ActionKind::Provider(provider)) => provider.undo || provider.compensate,
                _ => false,
            };
            require(
                reversible,
                "an inverse needs an action that can be reversed",
            )?;
            let fields = fields(target.root.as_ref(), target)?;
            require(
                fields.keys().eq(&["operation", "receipt", "target"])
                    && identity.fields == ["operation"],
                "an inverse is identified by the operation it reverses",
            )?;
            fields
                .into_values()
                .try_for_each(|of| check_text(of, target))
        }
    }
}

fn check_applied(allocation: &pb::Action, action: Option<&pb::Action>) -> Result {
    let Some((action, ActionKind::Provider(provider))) =
        action.and_then(|action| Some((action, action.kind.as_ref()?)))
    else {
        return Err("applied_by needs a provider".to_string());
    };
    require(
        !(provider.update || provider.undo || provider.compensate),
        "applied_by needs a commit-only provider",
    )?;
    require(
        action.target == allocation.target && action.identity == allocation.identity,
        "an allocation and its provider need the same target and identity",
    )
}

fn check_pool(pool: &pb::Pool, names: &Names) -> Result {
    check_number(pool.window_ms, 0)?;
    require(
        !pool.reusable || pool.window_ms == 0,
        "a pool is reusable or has a window",
    )?;
    match pool.supply.as_ref().ok_or("a supply is required")? {
        Supply::Fixed(units) => check_number(*units, 0),
        Supply::Live(live) => check_live(live, names),
        Supply::SampledBy(name) => {
            check_sampled(pool, names.observables.get(name.as_str()).copied())
        }
    }
}

fn check_live(live: &pb::LiveSupply, names: &Names) -> Result {
    let view = names
        .views
        .get(live.view.as_str())
        .ok_or_else(|| format!("unknown view: {}", live.view))?;
    let mut used = BTreeSet::new();
    match live.limit.as_ref().ok_or("a limit is required")? {
        Limit::Fixed(units) => check_number(*units, 0)?,
        Limit::Field(field) => {
            require(!field.is_empty(), "a limit field cannot be empty")?;
            used.insert(field);
        }
    }
    if !live.price_field.is_empty() {
        used.insert(&live.price_field);
    }
    require(
        !used.is_empty(),
        "a pool over a view needs a limit or price field",
    )?;
    let used: Vec<_> = used.into_iter().collect();
    check_known("live fields", &used, |name| {
        view.live_fields.iter().any(|field| field == name)
    })
}

fn check_sampled(pool: &pb::Pool, by: Option<&pb::Observable>) -> Result {
    require(
        pool.window_ms == 0 && !pool.reusable,
        "a sampled pool has no window and is not reusable",
    )?;
    let by = by
        .filter(|by| by.ttl_ms != 0 && by.rules.is_none())
        .ok_or("a sampled pool needs an observable with a TTL and no rules")?;
    let (args, items) = tuple(by.args.as_ref())?;
    let [key] = items else {
        return Err("a sampled pool needs an observable with one key".to_string());
    };
    check_text(Some(key), args)?;
    let result = checked(by.result.as_ref())?;
    check_integer(result.root.as_ref(), result)
}

fn check_function(function: &pb::Function, names: &Names) -> Result {
    let result = checked(function.result.as_ref())?;
    let is_view = |name: &str| names.views.contains_key(name);
    let is_action = |name: &str| names.actions.contains_key(name);
    check_known("views", &function.views, is_view)?;
    check_known("outputs", &function.outputs, |name| {
        names.functions.contains_key(name) && !names.is_compute(name)
    })?;
    check_known("calls", &function.calls, |name| names.is_compute(name))?;
    check_known("observables", &function.observes, |name| {
        names.observables.contains_key(name)
    })?;
    check_known("maintained actions", &function.maintain, is_action)?;
    check_known("committed actions", &function.commit, is_action)?;
    if !function.settings.is_empty() {
        require(
            values::canonical(&function.settings)? == function.settings,
            "expected canonical JSON",
        )?;
    }
    for name in &function.maintain {
        let maintainable = match names.action_kind(name) {
            Some(ActionKind::Allocation(_)) => true,
            Some(ActionKind::Provider(provider)) => provider.undo,
            _ => false,
        };
        if !maintainable {
            return Err(format!("maintain needs an undo handler: {name}"));
        }
    }
    // Each header names every change that its calls can make. Checking the direct calls of every
    // function covers the calls of those too.
    for name in &function.calls {
        let callee = names.functions[name.as_str()];
        let covers = |has: &[String], needs: &[String]| needs.iter().all(|n| has.contains(n));
        if !covers(&function.maintain, &callee.maintain)
            || !covers(&function.commit, &callee.commit)
        {
            return Err(format!("list the actions of {name}"));
        }
    }
    match function.kind.as_ref().ok_or("a function needs a kind")? {
        FunctionKind::Compute(compute) => tuple(compute.args.as_ref()).map(|_| ()),
        FunctionKind::Workflow(workflow) => check_known("driver", &[&workflow.over], is_view),
        FunctionKind::Decision(decision) => {
            check_known("driver", &[&decision.over], is_view)?;
            check_decision(function, decision, result, names)
        }
    }
}

fn check_decision(
    function: &pb::Function,
    decision: &pb::Decision,
    result: &pb::Schema,
    names: &Names,
) -> Result {
    require(
        function.calls.is_empty()
            && function.observes.is_empty()
            && function.maintain.is_empty()
            && function.commit.is_empty()
            && function.outputs.iter().all(|name| names.is_decision(name)),
        "a decision can only read views and other decisions",
    )?;
    check_rules(decision.rules.as_ref())?;
    let Some(page) = &decision.page else {
        return Ok(());
    };
    require(
        decision.rules.is_none(),
        "a decision with a page has no rules",
    )?;
    check_number(page.limit.into(), 1)?;
    let row = checked(names.views[decision.over.as_str()].row.as_ref())?;
    let columns = fields(row.root.as_ref(), row)?;
    let items = list(columns.get(page.items.as_str()).copied().flatten(), row)?;
    let record = fields(items.item.as_deref(), row)?;
    check_text(record.get(page.key.as_str()).copied().flatten(), row)?;
    list(result.root.as_ref(), result).map(|_| ())
}

/// Check what a decision or an allocation can depend on, through any number of calls.
///
/// The engine settles those without asking a worker again, so it has to notice each change to what
/// they depend on. It cannot do that for the result of a workflow or an answer that expires. Every
/// name must be known already.
fn check_dependencies(root: &pb::Function, names: &Names) -> Result {
    let acts = || {
        let mut actions = root.maintain.iter().chain(&root.commit);
        actions.any(|name| names.is_local(name))
    };
    // The caller of a compute lists its allocations, so the workflow covers them.
    if names.is_compute(&root.name) || !(names.is_decision(&root.name) || acts()) {
        return Ok(());
    }
    let mut pending = vec![root.name.as_str()];
    let mut seen = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if !seen.insert(name) {
            continue;
        }
        let function = names.functions[name];
        if !function
            .outputs
            .iter()
            .all(|output| names.is_decision(output))
        {
            return Err(format!(
                "function {}: allocations require direct views or final outputs, including in {name}",
                root.name
            ));
        }
        let expires = |observed: &String| names.observables[observed.as_str()].ttl_ms != 0;
        if function.observes.iter().any(expires) {
            return Err(format!(
                "function {}: allocations cannot depend on expiring observations, including in {name}",
                root.name
            ));
        }
        pending.extend(function.calls.iter().map(String::as_str));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    /// The valid application that the Python contract tests use.
    fn application() -> pb::Application {
        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/contracts/vectors.json")).unwrap();
        let hex = vectors["application"]["bytes"].as_str().unwrap();
        let raw: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect();
        pb::Application::decode(raw.as_slice()).unwrap()
    }

    fn function<'a>(app: &'a mut pb::Application, name: &str) -> &'a mut pb::Function {
        app.functions.iter_mut().find(|f| f.name == name).unwrap()
    }

    fn action<'a>(app: &'a mut pb::Application, name: &str) -> &'a mut pb::Action {
        app.actions.iter_mut().find(|a| a.name == name).unwrap()
    }

    fn provider<'a>(app: &'a mut pb::Application, name: &str) -> &'a mut pb::Provider {
        match &mut action(app, name).kind {
            Some(ActionKind::Provider(provider)) => provider,
            _ => panic!("{name} is not a provider"),
        }
    }

    fn pool<'a>(app: &'a mut pb::Application, name: &str) -> &'a mut pb::Pool {
        app.pools.iter_mut().find(|p| p.name == name).unwrap()
    }

    fn observable<'a>(app: &'a mut pb::Application, name: &str) -> &'a mut pb::Observable {
        app.observables.iter_mut().find(|o| o.name == name).unwrap()
    }

    #[track_caller]
    fn rejects(edit: impl FnOnce(&mut pb::Application), expected: &str) {
        let mut app = application();
        edit(&mut app);
        let error = validate(&app).unwrap_err();
        assert!(error.contains(expected), "{error:?} lacks {expected:?}");
    }

    #[test]
    fn accepts_the_fixture() {
        validate(&application()).unwrap();
    }

    #[test]
    fn names_have_one_spelling() {
        for name in ["a", "a@b", "a.b", "a\nb"] {
            assert!(is_name(name), "{name:?}");
        }
        for name in ["", "@a", "a/b", "a:b", "a\0"] {
            assert!(!is_name(name), "{name:?}");
        }
        assert!(is_relation("app.orders"));
        for name in ["orders", ".orders", "app.", "a.b.c", "app.a\0"] {
            assert!(!is_relation(name), "{name:?}");
        }
        rejects(
            |app| app.views.swap(0, 1),
            "view names must be nonempty, unique and sorted",
        );
    }

    #[test]
    fn numbers_stay_in_range() {
        rejects(
            |app| pool(app, "tokens").window_ms = MAX_NUMBER + 1,
            "from 0",
        );
        rejects(
            |app| provider(app, "charge").timeout_ms = 0,
            "action charge: expected a whole number from 1",
        );
        let mut app = application();
        pool(&mut app, "tokens").window_ms = MAX_NUMBER;
        validate(&app).unwrap();
    }

    #[test]
    fn an_absent_schema_is_invalid() {
        rejects(|app| app.views[0].row = None, "a type needs a kind");
        rejects(
            |app| function(app, "sell").result = None,
            "a type needs a kind",
        );
    }

    #[test]
    fn actions_match_their_lifecycle() {
        rejects(
            |app| provider(app, "charge").undo = false,
            "can be reversed",
        );
        rejects(
            |app| provider(app, "purchase").compensate = true,
            "commit-only",
        );
        rejects(
            |app| {
                action(app, "purchase")
                    .identity
                    .as_mut()
                    .unwrap()
                    .fields
                    .truncate(1)
            },
            "same target and identity",
        );
        rejects(
            |app| {
                let mut second = action(app, "charge$compensate").clone();
                second.name = "undo".into();
                app.actions.push(second);
            },
            "only one inverse",
        );
        rejects(
            |app| {
                let mut second = action(app, "reserve").clone();
                second.name = "reserve2".into();
                app.actions.push(second);
            },
            "only one allocation",
        );
    }

    #[test]
    fn pools_match_their_supply() {
        rejects(
            |app| pool(app, "gpus").window_ms = 1,
            "reusable or has a window",
        );
        rejects(|app| pool(app, "stock").reusable = true, "not reusable");
        rejects(
            |app| pool(app, "stock").supply = None,
            "a supply is required",
        );
        rejects(
            |app| pool(app, "stock").supply = Some(Supply::SampledBy("model".into())),
            "with a TTL and no rules",
        );
        rejects(
            |app| {
                let Some(Supply::Live(live)) = &mut pool(app, "credit").supply else {
                    panic!("credit is not live");
                };
                live.limit = Some(Limit::Fixed(1));
            },
            "a limit or price field",
        );
        rejects(
            |app| app.counters[0].name = "credit".into(),
            "both a pool and a counter: credit",
        );
    }

    #[test]
    fn a_header_lists_the_actions_of_its_calls() {
        rejects(
            |app| function(app, "quote").commit.push("charge".into()),
            "function fulfill: list the actions of quote",
        );
    }

    #[test]
    fn allocations_depend_only_on_what_the_engine_tracks() {
        rejects(
            |app| function(app, "fulfill").outputs.push("sell".into()),
            "function fulfill: allocations require direct views or final outputs, including in fulfill",
        );
        rejects(
            |app| function(app, "quote").outputs.push("sell".into()),
            "including in quote",
        );
        rejects(
            |app| observable(app, "model").ttl_ms = 5,
            "function fulfill: allocations cannot depend on expiring observations, including in quote",
        );
        // A workflow without an allocation can read any result.
        let mut app = application();
        function(&mut app, "sell").outputs.push("fulfill".into());
        validate(&app).unwrap();
    }

    #[test]
    fn settings_are_canonical() {
        rejects(
            |app| function(app, "quote").settings = r#"{"b":1,"a":2}"#.into(),
            "canonical",
        );
    }

    #[test]
    fn a_page_is_a_list_of_records_with_text_keys() {
        fn page(app: &mut pb::Application) -> &mut pb::Page {
            match &mut function(app, "screen").kind {
                Some(FunctionKind::Decision(decision)) => decision.page.as_mut().unwrap(),
                _ => panic!("screen is not a decision"),
            }
        }
        rejects(|app| page(app).limit = 0, "from 1");
        rejects(
            |app| page(app).items = "missing".into(),
            "expected type list",
        );
        rejects(|app| page(app).key = "units".into(), "expected type text");
    }
}
