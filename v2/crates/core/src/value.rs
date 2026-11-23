//! Wire JSON retains number text. Canonical identity JSON follows JCS.
use crate::{Error, Result};
use bigdecimal::BigDecimal;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::str::FromStr;

pub fn parse(json: &str) -> Result<Value> {
    serde_json::from_str(json).map_err(|e| Error::usage(format!("invalid JSON: {e}")))
}
pub fn canonical(value: &Value) -> Result<String> {
    match value {
        Value::Null => Ok("null".into()),
        Value::Bool(b) => Ok(b.to_string()),
        Value::String(s) => Ok(serde_json::to_string(s).expect("string JSON")),
        Value::Number(n) => canonical_number(&n.to_string()),
        Value::Array(a) => Ok(format!(
            "[{}]",
            a.iter()
                .map(canonical)
                .collect::<Result<Vec<_>>>()?
                .join(",")
        )),
        Value::Object(o) => {
            let mut keys: Vec<_> = o.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            let members = keys
                .into_iter()
                .map(|k| {
                    Ok(format!(
                        "{}:{}",
                        serde_json::to_string(k).expect("key JSON"),
                        canonical(&o[k])?
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("{{{}}}", members.join(",")))
        }
    }
}
fn canonical_number(text: &str) -> Result<String> {
    let bad = || {
        Error::new(
            "CanonicalizationError",
            format!("{text} is not representable as JCS"),
        )
    };
    let double: f64 = text.parse().map_err(|_| bad())?;
    if !double.is_finite() {
        return Err(bad());
    }
    let mut buffer = ryu_js::Buffer::new();
    let rendered = if double == 0.0 {
        "0"
    } else {
        buffer.format(double)
    };
    // Compare decimal values, not f64 equality: parsing must not silently round exact wire numbers.
    let original = BigDecimal::from_str(text).map_err(|_| bad())?;
    let rounded = BigDecimal::from_str(rendered).map_err(|_| bad())?;
    if original != rounded {
        return Err(bad());
    }
    if !text.contains(['.', 'e', 'E']) && text != rendered {
        return Err(bad());
    }
    Ok(rendered.into())
}
pub fn hash(tag: &str, doc: Value) -> Result<String> {
    let canonical = canonical(&serde_json::json!([tag, 1, doc]))?;
    Ok(format!("{:x}", Sha256::digest(canonical.as_bytes()))[..32].into())
}
