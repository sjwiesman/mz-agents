use crate::{
    Error, Result,
    value::{canonical, hash},
};
use serde_json::{Value, json};

fn location(workflow: &str, case: &str, scope: Option<&str>) -> Value {
    let mut v = json!({"workflow": workflow, "case": case});
    if let Some(s) = scope {
        v["scope"] = json!(s);
    }
    v
}
pub fn call(workflow: &str, case: &str, scope: Option<&str>, request: &Value) -> Result<String> {
    let mut doc = location(workflow, case, scope);
    let mut request = request.clone();
    let fields = request
        .as_object_mut()
        .ok_or_else(|| Error::usage("call request must be an object"))?;
    fields.remove("fresh_for_ms");
    if fields.get("kind").and_then(Value::as_str) == Some("model") {
        fields.entry("output_schema").or_insert(Value::Null);
        fields.entry("params").or_insert(json!({}));
        fields.entry("salt").or_insert(Value::Null);
    }
    doc["request"] = request;
    hash("call", doc)
}
pub fn keyed_call(workflow: &str, case: &str, scope: Option<&str>, key: &str) -> Result<String> {
    let mut doc = location(workflow, case, scope);
    doc["key"] = json!(key);
    hash("keyed_call", doc)
}
pub fn approval(
    workflow: &str,
    case: &str,
    scope: Option<&str>,
    name: &str,
    material: Value,
) -> Result<String> {
    let mut doc = location(workflow, case, scope);
    doc["name"] = json!(name);
    doc["material"] = material;
    hash("approval", doc)
}
pub fn effect_key(fields: &[String], args: &Value, compensates: Option<&str>) -> Result<String> {
    let mut values: Vec<_> = fields
        .iter()
        .map(|f| {
            args.get(f)
                .cloned()
                .ok_or_else(|| Error::usage(format!("missing action key {f}")))
        })
        .collect::<Result<_>>()?;
    if let Some(id) = compensates {
        values.push(json!(id));
    }
    canonical(&json!(values))
}
pub fn effect(action: &str, key: &str, args: &Value, issue: u64) -> Result<String> {
    hash(
        "effect",
        json!({"action":action,"key":key,"args":args,"issue":issue}),
    )
}

/// JSON numeric equality without converting exact wire numbers to floats.
pub fn equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => {
            a.to_string().parse::<bigdecimal::BigDecimal>().ok()
                == b.to_string().parse::<bigdecimal::BigDecimal>().ok()
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|b| equal(v, b)))
        }
        _ => a == b,
    }
}
