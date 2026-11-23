//! Stateless entry points shared by bindings and SDK registration.
use crate::{Error, Outcome, Result, identity, keys, strings, text, value};
use serde_json::{Value, json};

pub fn dispatch(command: &str) -> String {
    let result = value::parse(command).and_then(|c| operation(&c));
    serde_json::to_string(&match result {
        Ok(value) => Outcome::ready(value),
        Err(error) => error.into(),
    })
    .expect("protocol JSON")
}
fn operation(c: &Value) -> Result<Value> {
    match text(c, "op")? {
        "canonical" => Ok(json!(value::canonical(&c["value"])?)),
        "identity" => Ok(json!(value::hash(text(c, "tag")?, c["value"].clone())?)),
        "build_key" => {
            let parts = strings(&c["parts"])?;
            Ok(json!(keys::build(
                text(c, "prefix")?,
                &parts.iter().map(String::as_str).collect::<Vec<_>>()
            )?))
        }
        "parse_key" => {
            let (prefix, parts) = keys::parse(text(c, "key")?)?;
            Ok(json!({"prefix":prefix,"parts":parts}))
        }
        "normalize_identity" => Ok(normalize_defaults(
            &c["value"],
            &c["schema"],
            &c["schema"],
            &strings(c.get("keep").unwrap_or(&json!([])))?,
        )),
        "prepare_manifest" => prepare_manifest(c),
        "validate_body_request" => {
            let request = &c["request"];
            if request["protocol"] != 1 || request["attempt"].as_u64().is_none_or(|a| a == 0) {
                return Err(Error::usage("invalid body request protocol or attempt"));
            }
            text(request, "workflow")?;
            if c["kind"] == "act" {
                if request["effect_id"] != request["idempotency_key"]
                    || !keys::fingerprint(text(request, "effect_id")?)
                {
                    return Err(Error::usage("invalid effect idempotency key"));
                }
                text(request, "action")?;
            } else {
                if !keys::fingerprint(text(request, "fingerprint")?) {
                    return Err(Error::usage("invalid tool fingerprint"));
                }
                text(request, "tool")?;
                text(request, "version")?;
            }
            Ok(Value::Null)
        }
        "verify" => Ok(json!(crate::verify::verify(
            &c["manifest"],
            &c["request"],
            &c["response"]
        )?)),
        "classify_failure" => {
            let kind = text(c, "kind")?;
            let stage = text(c, "stage")?;
            let category = if stage == "decode"
                || stage == "result"
                || c["declared_permanent"] == true
                || c["error_kind"] == "PermanentError"
            {
                "permanent"
            } else if c["error_kind"] == "RetryableError" {
                "retryable"
            } else if kind == "act" && c["error_kind"] == "OutcomeUnknownError" {
                "unknown"
            } else if kind == "tool" || c["idempotent"] == true {
                "retryable"
            } else {
                "unknown"
            };
            Ok(json!(category))
        }
        _ => Err(Error::usage("unknown protocol operation")),
    }
}
pub(crate) fn normalize_defaults(
    value: &Value,
    schema: &Value,
    root: &Value,
    keep: &[String],
) -> Value {
    let schema = schema["$ref"]
        .as_str()
        .and_then(|r| r.strip_prefix('#'))
        .and_then(|r| root.pointer(r))
        .unwrap_or(schema);
    match value {
        Value::Object(fields) => {
            let mut out = serde_json::Map::new();
            for (key, value) in fields {
                let child_schema = &schema["properties"][key];
                if !keep.contains(key)
                    && child_schema
                        .get("default")
                        .is_some_and(|default| identity::equal(value, default))
                {
                    continue;
                }
                out.insert(
                    key.clone(),
                    normalize_defaults(value, child_schema, root, &[]),
                );
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let child = schema["prefixItems"].get(i).unwrap_or(&schema["items"]);
                    normalize_defaults(v, child, root, &[])
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}
fn prepare_manifest(c: &Value) -> Result<Value> {
    let mut manifest = c["manifest"].clone();
    if manifest["protocol"] != 1 {
        return Err(Error::usage("unsupported manifest protocol"));
    }
    text(&manifest, "code_version")?;
    let actions = manifest["actions"]
        .as_array()
        .ok_or_else(|| Error::usage("manifest actions must be an array"))?
        .clone();
    let tools = manifest["tools"]
        .as_array()
        .ok_or_else(|| Error::usage("manifest tools must be an array"))?
        .clone();
    for list in [actions.as_slice(), tools.as_slice()] {
        unique_names(list, "name")?;
    }
    for action in &actions {
        let fields = strings(&action["key"])?;
        if fields.is_empty() {
            return Err(Error::usage("action needs key fields"));
        }
        if action["args_schema"]["properties"]
            .as_object()
            .is_some_and(|properties| fields.iter().any(|f| !properties.contains_key(f)))
        {
            return Err(Error::usage("action key is not in args schema"));
        }
        if !matches!(
            action["idempotency"]["kind"].as_str(),
            Some("idempotent" | "not_idempotent")
        ) {
            return Err(Error::usage("invalid action idempotency"));
        }
        if !action["undo"].is_null() && !actions.iter().any(|a| a["name"] == action["undo"]) {
            return Err(Error::usage("undo action is not served"));
        }
        if !matches!(action["on_conflict"].as_str(), Some("hold" | "first")) {
            return Err(Error::usage("invalid conflict policy"));
        }
    }
    let mut views: Vec<Value> = Vec::new();
    for view in manifest["views"]
        .as_array()
        .ok_or_else(|| Error::usage("manifest views must be an array"))?
    {
        let relation = text(view, "relation")?;
        let fields = strings(&view["columns"])?;
        if fields.is_empty() {
            return Err(Error::usage("view needs columns"));
        }
        if let Some(prior) = views.iter_mut().find(|v| v["relation"] == relation) {
            if prior["key"] != view["key"] {
                return Err(Error::usage("view declared with conflicting keys"));
            }
            let mut columns = strings(&prior["columns"])?;
            columns.extend(fields);
            prior["columns"] = json!(crate::unique(columns));
        } else {
            views.push(view.clone());
        }
    }
    manifest["views"] = json!(views);
    let action_names: Vec<_> = actions.iter().map(|a| a["name"].clone()).collect();
    let tool_names: Vec<_> = tools.iter().map(|t| t["name"].clone()).collect();
    let mut workflows = manifest["workflows"]
        .as_array()
        .ok_or_else(|| Error::usage("manifest workflows must be an array"))?
        .clone();
    for name in c["checks"].as_array().unwrap_or(&Vec::new()) {
        if !action_names.contains(name) {
            return Err(Error::usage("check action not served"));
        }
        workflows.push(json!({"name":format!("hold:{}",name.as_str().ok_or_else(|| Error::usage("invalid check name"))?),"cases":null,"check":{"kind":"hold","action":name},"undo":null,"revisit":null,"uses":{"actions":[],"tools":[],"children":[]}}));
    }
    for action in &actions {
        if !action["undo"].is_null() {
            workflows.push(json!({"name":format!("undo:{}",text(action,"name")?),"cases":null,"check":null,"undo":{"action":action["name"]},"revisit":null,"uses":{"actions":action_names,"tools":tool_names,"children":[]}}));
        }
    }
    for name in c["revisits"].as_array().unwrap_or(&Vec::new()) {
        let original = workflows
            .iter()
            .find(|w| w["name"] == *name)
            .ok_or_else(|| Error::usage("revisit workflow not served"))?
            .clone();
        workflows.push(json!({"name":format!("revisit:{}",name.as_str().ok_or_else(|| Error::usage("invalid revisit name"))?),"cases":null,"check":null,"undo":null,"revisit":{"workflow":name},"uses":original["uses"]}));
    }
    unique_names(&workflows, "name")?;
    let workflow_names: Vec<_> = workflows.iter().map(|w| w["name"].clone()).collect();
    for wf in &workflows {
        for (group, names) in [
            ("actions", &action_names),
            ("tools", &tool_names),
            ("children", &workflow_names),
        ] {
            for name in wf["uses"][group]
                .as_array()
                .ok_or_else(|| Error::usage("workflow uses must be arrays"))?
            {
                if !names.contains(name) {
                    return Err(Error::usage(format!("undeclared {group} reference")));
                }
            }
        }
        if !wf["cases"].is_null() {
            let case = &wf["cases"];
            if case["key"].is_null()
                || !views
                    .iter()
                    .any(|v| v["relation"] == case["relation"] && v["key"] == case["key"])
            {
                return Err(Error::usage("invalid case view"));
            }
        }
    }
    manifest["workflows"] = json!(workflows);
    Ok(manifest)
}
fn unique_names(values: &[Value], field: &str) -> Result<()> {
    let mut names = Vec::new();
    for value in values {
        let name = text(value, field)?;
        if name.is_empty() || names.contains(&name) {
            return Err(Error::usage("empty or duplicate declaration name"));
        }
        names.push(name);
    }
    Ok(())
}
