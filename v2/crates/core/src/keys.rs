use crate::{Error, Result};

pub fn escape(s: &str) -> String {
    s.replace('%', "%25")
        .replace('/', "%2F")
        .replace('|', "%7C")
}
pub fn unescape(s: &str) -> String {
    s.replace("%2F", "/")
        .replace("%7C", "|")
        .replace("%25", "%")
}
fn arity(prefix: &str) -> Option<usize> {
    match prefix {
        "result:" | "outcome:" => Some(1),
        "input:" | "result:case:" | "version:" | "undoable:" => Some(2),
        "row:" | "after:" | "race:" | "events:" | "sealed:" | "checkpoint:" => Some(3),
        "events_since:" => Some(4),
        _ => None,
    }
}
pub fn build(prefix: &str, parts: &[&str]) -> Result<String> {
    let key = format!(
        "{}{}",
        prefix,
        parts
            .iter()
            .map(|p| escape(p))
            .collect::<Vec<_>>()
            .join("/")
    );
    parse(&key)?;
    Ok(key)
}
pub fn parse(key: &str) -> Result<(String, Vec<String>)> {
    let prefix = [
        "result:case:",
        "row:",
        "input:",
        "result:",
        "after:",
        "race:",
        "outcome:",
        "events:",
        "events_since:",
        "version:",
        "undoable:",
        "sealed:",
        "checkpoint:",
    ]
    .into_iter()
    .find(|p| key.starts_with(p))
    .ok_or_else(|| Error::new("InvalidKey", "unknown key prefix"))?;
    let parts: Vec<_> = key[prefix.len()..].split('/').collect();
    if Some(parts.len()) != arity(prefix) || parts.iter().any(|p| !valid_component(p)) {
        return Err(Error::new("InvalidKey", format!("invalid key {key}")));
    }
    if matches!(prefix, "result:" | "outcome:") && !fingerprint(parts[0]) {
        return Err(Error::new("InvalidKey", "expected a fingerprint"));
    }
    if prefix == "events_since:" && !parts[3].bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::new("InvalidKey", "invalid event offset"));
    }
    Ok((prefix.into(), parts.into_iter().map(unescape).collect()))
}
fn valid_component(s: &str) -> bool {
    if s.is_empty() || s.contains('|') {
        return false;
    }
    let mut rest = s;
    while let Some(i) = rest.find('%') {
        rest = &rest[i..];
        if !["%25", "%2F", "%7C"].iter().any(|e| rest.starts_with(e)) {
            return false;
        }
        rest = &rest[3..];
    }
    true
}
pub fn fingerprint(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub fn common_scope(a: Option<&str>, b: Option<&str>) -> Option<String> {
    let (a, b) = (a?, b?);
    let parts: Vec<_> = a
        .split('/')
        .zip(b.split('/'))
        .take_while(|(a, b)| a == b)
        .map(|(a, _)| a)
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}
