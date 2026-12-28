//! Canonical JSON, structural schemas and identity.
//!
//! A value has one text, so processes in different languages can compare and hash it. The rules are
//! those of `mz_workflows_contracts.values`, and `tests/contracts` holds the cases both must pass.
//! Every recursion here has a limit, so hostile input is an error and never exhausts the stack.
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use prost::Message;
use serde_json::{Number, Value};

use crate::proto::mz_workflows::host::{ValueRequest, ValueResult, value_request, value_result};
use crate::proto::mz_workflows_contracts as pb;
use pb::r#type::{Kind, Scalar};

#[cfg(test)]
mod tests;

/// The levels of a value, of a type, and of the references and unions in front of one value.
const MAX_DEPTH: usize = 100;
/// The types that one type can expand to, counting the references and unions on the way.
const MAX_EXPANSION: usize = 10_000;
/// Nested calls that match one value. Each level of a value can add a few unions.
const MAX_NESTING: usize = 512;

type Types<'a> = BTreeMap<&'a str, &'a pb::Type>;

/// An absent message reads as an empty one, which every check rejects because it has no kind.
static EMPTY: pb::Type = pb::Type { kind: None };

/// Canonicalize, validate or identify one value, as a serialized `ValueRequest` asks.
pub fn value(input: &[u8]) -> Vec<u8> {
    let result = match answer(input) {
        Ok(value) => value_result::Result::Value(value),
        Err(error) => value_result::Result::Error(error),
    };
    ValueResult {
        result: Some(result),
    }
    .encode_to_vec()
}

fn answer(input: &[u8]) -> Result<String, String> {
    use value_request::Operation::{Canonicalize, Identify, Validate};
    let ValueRequest { json, operation } = crate::decode_message("value request", input)?;
    // Matching a value and deriving a key both rely on a checked schema.
    let checked = |raw: &[u8]| {
        let mut schema: pb::Schema = crate::decode_message("schema", raw)?;
        crate::registration::sort_schema(&mut schema)?;
        check_schema(&schema)?;
        Ok::<_, String>(schema)
    };
    match operation.ok_or("a value request needs an operation")? {
        Canonicalize(_) => canonical(&json),
        Validate(of) => {
            decode(&checked(&of.schema)?, &json)?;
            Ok(json)
        }
        Identify(of) => {
            let schema = checked(&of.schema)?;
            let identity = crate::decode_message("identity", &of.identity)?;
            check_identity(&identity, &schema)?;
            identify(&identity, &schema, &json)
        }
    }
}

/// The canonical text of any JSON text.
///
/// `{"b": 1e0, "a": -0}` becomes `{"a":0,"b":1.0}`. A repeated key is an error, because dropping one
/// of its values would hide a mistake.
pub fn canonical(json: &str) -> Result<String, String> {
    render(&parse(json)?)
}

/// Read canonical text. Any other spelling of the value is an error.
fn loads(text: &str) -> Result<Value, String> {
    let value = parse(text)?;
    if render(&value)? != text {
        return Err("expected canonical JSON".into());
    }
    Ok(value)
}

pub(crate) fn parse(text: &str) -> Result<Value, String> {
    let (integers, members) = scan(text)?;
    let value = serde_json::from_str(integers.as_deref().unwrap_or(text))
        .map_err(|_| String::from("invalid JSON"))?;
    // The parser keeps one value for each key.
    if count_members(&value) != members {
        return Err("an object names a key once".into());
    }
    Ok(value)
}

/// Check what the parser does not report: it reads `-0` and integers beyond 64 bits as binary64.
///
/// Returns the text with `-0` replaced by `0` if there is any, and the number of object members. Text
/// that is not JSON passes through for the parser to reject.
fn scan(text: &str) -> Result<(Option<String>, usize), String> {
    let bytes = text.as_bytes();
    let (mut clean, mut copied, mut members) = (String::new(), 0, 0);
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'"' => {
                at += 1;
                while at < bytes.len() && bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
                at += 1;
            }
            b':' => {
                members += 1;
                at += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = at;
                while at < bytes.len()
                    && matches!(bytes[at], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    at += 1;
                }
                let token = &text[start..at];
                if token == "-0" {
                    clean.push_str(&text[copied..start]);
                    clean.push('0');
                    copied = at;
                } else if digits(token.strip_prefix('-').unwrap_or(token))
                    && token.parse::<i64>().is_err()
                {
                    return Err("an integer has at most 64 bits".into());
                }
            }
            _ => at += 1,
        }
    }
    if copied == 0 {
        return Ok((None, members));
    }
    clean.push_str(&text[copied..]);
    Ok((Some(clean), members))
}

/// The parser limits the depth of a value to 127, so this recursion is bounded.
fn count_members(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.iter().map(count_members).sum(),
        Value::Object(map) => map.len() + map.values().map(count_members).sum::<usize>(),
        _ => 0,
    }
}

pub(crate) fn render(value: &Value) -> Result<String, String> {
    let mut out = String::new();
    write(value, 0, &mut out)?;
    Ok(out)
}

fn write(value: &Value, depth: usize, out: &mut String) -> Result<(), String> {
    if depth == MAX_DEPTH && matches!(value, Value::Array(_) | Value::Object(_)) {
        return Err(format!("a value has at most {MAX_DEPTH} levels"));
    }
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(&number_text(number)?),
        Value::String(text) => write_text(text, out)?,
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write(item, depth + 1, out)?;
            }
            out.push(']');
        }
        // The map sorts its keys as UTF-8, which is the order of their code points.
        Value::Object(map) => {
            out.push('{');
            for (i, (key, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_text(key, out)?;
                out.push(':');
                write(item, depth + 1, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// Only quotes, backslashes and control characters below U+0020 are escaped.
fn write_text(text: &str, out: &mut String) -> Result<(), String> {
    out.push_str(&serde_json::to_string(text).map_err(|error| error.to_string())?);
    Ok(())
}

fn number_text(number: &Number) -> Result<String, String> {
    if let Some(integer) = number.as_i64() {
        return Ok(integer.to_string());
    }
    match number.as_f64() {
        Some(float) if number.is_f64() && float.is_finite() => Ok(float_text(float)),
        _ => Err("a number is a 64-bit integer or finite".into()),
    }
}

/// The shortest digits that read back as the same binary64, spelled like `repr` in Python: `0.0001`,
/// `1e-05`, `1000000000000000.0` and `1e+16`.
fn float_text(value: f64) -> String {
    let sign = if value.is_sign_negative() { "-" } else { "" };
    if value == 0.0 {
        return format!("{sign}0.0");
    }
    let mut buffer = ryu::Buffer::new();
    let shortest = buffer.format_finite(value.abs());
    let (mantissa, exponent) = shortest.split_once('e').unwrap_or((shortest, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    let significant = all.trim_start_matches('0');
    // The value is 0.DIGITS * 10^point.
    let point = whole.len() as i32 + exponent.parse::<i32>().unwrap_or(0)
        - (all.len() - significant.len()) as i32;
    let digits = significant.trim_end_matches('0');
    if !(-3..=16).contains(&point) {
        let (first, rest) = digits.split_at(1);
        let dot = if rest.is_empty() { "" } else { "." };
        return format!("{sign}{first}{dot}{rest}e{:+03}", point - 1);
    }
    if point <= 0 {
        return format!(
            "{sign}0.{}{digits}",
            "0".repeat(point.unsigned_abs() as usize)
        );
    }
    let point = point as usize;
    if digits.len() <= point {
        return format!("{sign}{digits}{}.0", "0".repeat(point - digits.len()));
    }
    format!("{sign}{}.{}", &digits[..point], &digits[point..])
}

fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Digits with an optional sign and fraction. Zero has no sign.
fn is_decimal(text: &str) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = match unsigned.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (unsigned, None),
    };
    let zero = unsigned.bytes().all(|byte| matches!(byte, b'0' | b'.'));
    digits(whole)
        && (whole == "0" || !whole.starts_with('0'))
        && fraction.is_none_or(digits)
        && !(zero && text.starts_with('-'))
}

/// `2026-12-24T09:30:00Z`, or with exactly six digits of a second that are not all zero.
fn is_timestamp(text: &str) -> bool {
    let shape = match text.len() {
        20 => "dddd-dd-ddTdd:dd:ddZ",
        27 => "dddd-dd-ddTdd:dd:dd.ddddddZ",
        _ => return false,
    };
    let fits = text.bytes().zip(shape.bytes()).all(|(byte, of)| match of {
        b'd' => byte.is_ascii_digit(),
        _ => byte == of,
    });
    if !fits {
        return false;
    }
    // The text is ASCII from here on.
    let part = |from: usize, to: usize| text[from..to].parse::<u32>().unwrap_or(u32::MAX);
    let (year, month, day) = (part(0, 4), part(5, 7), part(8, 10));
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    year >= 1
        && (1..=days).contains(&day)
        && part(11, 13) < 24
        && part(14, 16) < 60
        && part(17, 19) < 60
        && (text.len() == 20 || part(20, 26) > 0)
}

/// Read canonical text and check it against a schema that passed [`check_schema`].
pub(crate) fn decode(schema: &pb::Schema, text: &str) -> Result<Value, String> {
    let value = loads(text)?;
    let mut matcher = Matcher {
        known: definitions(schema),
        // Nested unions can try a value exponentially often. Ordinary schemas stay far below this.
        steps: text.len().saturating_mul(256).saturating_add(100_000),
    };
    match matcher.check(or_empty(schema.root.as_ref()), &value, 0) {
        Ok(()) => Ok(value),
        Err(_) if matcher.steps == 0 => Err("the value takes too long to check".into()),
        Err(error) => Err(format!("value{error}")),
    }
}

struct Matcher<'a> {
    known: Types<'a>,
    /// Zero fails every further check, so a union cannot hide that the work ran out.
    steps: usize,
}

impl<'a> Matcher<'a> {
    /// An error starts with the path from this value to the part that does not match.
    fn check(&mut self, mut of: &'a pb::Type, value: &Value, depth: usize) -> Result<(), String> {
        if depth == MAX_NESTING {
            self.steps = 0;
        }
        loop {
            if self.steps == 0 {
                return Err(String::new());
            }
            self.steps -= 1;
            let Some(Kind::Ref(name)) = &of.kind else {
                break;
            };
            of = lookup(&self.known, name)?;
        }
        let depth = depth + 1;
        let (ok, kind) = match (&of.kind, value) {
            (Some(Kind::Scalar(scalar)), _) => (scalar_matches(*scalar, value), "scalar"),
            (Some(Kind::Integer(of)), _) => {
                let ok = value.as_i64().is_some_and(|value| {
                    of.minimum.is_none_or(|low| low <= value)
                        && of.maximum.is_none_or(|high| value <= high)
                });
                (ok, "integer")
            }
            (Some(Kind::Text(of)), _) => {
                let ok = value
                    .as_str()
                    .is_some_and(|text| sized(of.min_length, of.max_length, text.chars().count()));
                (ok, "text")
            }
            (Some(Kind::Literal(of)), _) => (
                is_scalar(value) && of.values.contains(&render(value)?),
                "literal",
            ),
            (Some(Kind::List(of)), Value::Array(items))
                if sized(of.min_length, of.max_length, items.len()) =>
            {
                for (i, item) in items.iter().enumerate() {
                    self.check(or_empty(of.item.as_deref()), item, depth)
                        .map_err(|error| format!("[{i}]{error}"))?;
                }
                (true, "list")
            }
            (Some(Kind::Tuple(of)), Value::Array(items)) if items.len() == of.items.len() => {
                for (i, (part, item)) in of.items.iter().zip(items).enumerate() {
                    self.check(part, item, depth)
                        .map_err(|error| format!("[{i}]{error}"))?;
                }
                (true, "tuple")
            }
            (Some(Kind::Map(of)), Value::Object(map))
                if sized(of.min_length, of.max_length, map.len()) =>
            {
                for (key, item) in map {
                    self.check(
                        or_empty(of.key.as_deref()),
                        &Value::String(key.clone()),
                        depth,
                    )
                    .map_err(|error| format!(" key{error}"))?;
                    self.check(or_empty(of.value.as_deref()), item, depth)
                        .map_err(|error| format!(".{key}{error}"))?;
                }
                (true, "map")
            }
            // Field names are unique, so equal counts leave no room for an unknown key.
            (Some(Kind::Record(of)), Value::Object(map))
                if map.len() == of.fields.len()
                    && of.fields.iter().all(|field| map.contains_key(&field.name)) =>
            {
                for field in &of.fields {
                    self.check(or_empty(field.r#type.as_ref()), &map[&field.name], depth)
                        .map_err(|error| format!(".{}{error}", field.name))?;
                }
                (true, "record")
            }
            (Some(Kind::Union(of)), _) => {
                let ok = of
                    .options
                    .iter()
                    .any(|option| self.check(option, value, depth).is_ok());
                (ok, "union")
            }
            (Some(Kind::List(_)), _) => (false, "list"),
            (Some(Kind::Tuple(_)), _) => (false, "tuple"),
            (Some(Kind::Map(_)), _) => (false, "map"),
            (Some(Kind::Record(_)), _) => (false, "record"),
            (Some(Kind::Ref(_)) | None, _) => (false, "type"),
        };
        if ok {
            Ok(())
        } else {
            Err(format!(": not a valid {kind}"))
        }
    }
}

fn scalar_matches(scalar: i32, value: &Value) -> bool {
    match Scalar::try_from(scalar) {
        Ok(Scalar::Json) => true,
        Ok(Scalar::Null) => value.is_null(),
        Ok(Scalar::Boolean) => value.is_boolean(),
        Ok(Scalar::Number) => value.is_f64(),
        Ok(Scalar::Decimal) => value.as_str().is_some_and(is_decimal),
        Ok(Scalar::Timestamp) => value.as_str().is_some_and(is_timestamp),
        Ok(Scalar::Unspecified) | Err(_) => false,
    }
}

fn is_scalar(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

fn sized(min: u32, max: Option<u32>, length: usize) -> bool {
    min as usize <= length && max.is_none_or(|max| length <= max as usize)
}

fn or_empty(of: Option<&pb::Type>) -> &pb::Type {
    of.unwrap_or(&EMPTY)
}

fn definitions(schema: &pb::Schema) -> Types<'_> {
    let pairs = schema.definitions.iter();
    pairs
        .map(|of| (of.name.as_str(), or_empty(of.r#type.as_ref())))
        .collect()
}

fn lookup<'a>(known: &Types<'a>, name: &str) -> Result<&'a pb::Type, String> {
    known
        .get(name)
        .copied()
        .ok_or_else(|| format!("unknown definition: {name}"))
}

/// Sorting by code point gives a set of names one spelling.
fn ordered<'a>(what: &str, names: impl Iterator<Item = &'a str>) -> Result<(), String> {
    // Starting from the empty name also rejects an empty first name.
    let mut last = "";
    for name in names {
        if name <= last {
            return Err(format!("{what} must be nonempty, unique and sorted"));
        }
        last = name;
    }
    Ok(())
}

/// The types a value can have, behind references and unions. A type reached twice counts twice.
fn alternatives<'a>(of: &'a pb::Type, known: &Types<'a>) -> Result<Vec<&'a pb::Type>, String> {
    let mut expansion = Expansion {
        known,
        seen: Vec::new(),
        visited: 0,
        found: Vec::new(),
    };
    expansion.visit(of, 0)?;
    Ok(expansion.found)
}

struct Expansion<'a, 'k> {
    known: &'k Types<'a>,
    /// The references between the start and the current type.
    seen: Vec<&'a str>,
    visited: usize,
    found: Vec<&'a pb::Type>,
}

impl<'a> Expansion<'a, '_> {
    fn visit(&mut self, of: &'a pb::Type, depth: usize) -> Result<(), String> {
        self.visited += 1;
        if self.visited > MAX_EXPANSION {
            return Err(format!("a type has at most {MAX_EXPANSION} alternatives"));
        }
        if depth > MAX_DEPTH {
            return Err(format!(
                "at most {MAX_DEPTH} references and unions lead to a value"
            ));
        }
        match &of.kind {
            Some(Kind::Ref(name)) => {
                let target = lookup(self.known, name)?;
                if self.seen.contains(&name.as_str()) {
                    return Err(format!(
                        "{name} refers to itself without a value in between"
                    ));
                }
                self.seen.push(name);
                self.visit(target, depth + 1)?;
                self.seen.pop();
            }
            Some(Kind::Union(union)) => {
                for option in &union.options {
                    self.visit(option, depth + 1)?;
                }
            }
            _ => self.found.push(of),
        }
        Ok(())
    }
}

/// The one type behind references. The caller checks its kind.
pub(crate) fn only<'a>(ty: &'a pb::Type, schema: &'a pb::Schema) -> Result<&'a pb::Type, String> {
    match alternatives(ty, &definitions(schema))?.as_slice() {
        [one] => Ok(one),
        _ => Err("expected a single type".into()),
    }
}

pub fn check_schema(s: &pb::Schema) -> Result<(), String> {
    ordered(
        "definitions",
        s.definitions.iter().map(|of| of.name.as_str()),
    )?;
    let known = definitions(s);
    check_type(or_empty(s.root.as_ref()), &known, 0)?;
    known.values().try_for_each(|of| check_type(of, &known, 0))
}

fn check_type<'a>(of: &'a pb::Type, known: &Types<'a>, depth: usize) -> Result<(), String> {
    if depth == MAX_DEPTH {
        return Err(format!("a type has at most {MAX_DEPTH} levels"));
    }
    let depth = depth + 1;
    match &of.kind {
        None => return Err("a type needs a kind".into()),
        // Reaching every alternative finds unknown references and endless ones.
        Some(Kind::Ref(_)) => {
            alternatives(of, known)?;
        }
        Some(Kind::Scalar(scalar)) => {
            if matches!(Scalar::try_from(*scalar), Err(_) | Ok(Scalar::Unspecified)) {
                return Err("unknown scalar".into());
            }
        }
        Some(Kind::Integer(of)) => {
            if matches!((of.minimum, of.maximum), (Some(low), Some(high)) if low > high) {
                return Err("no integer fits the bounds".into());
            }
        }
        Some(Kind::Text(of)) => check_sizes(of.min_length, of.max_length)?,
        Some(Kind::Literal(of)) => {
            ordered("literal values", of.values.iter().map(String::as_str))?;
            let mut scalars = !of.values.is_empty();
            for value in &of.values {
                scalars &= is_scalar(&loads(value)?);
            }
            if !scalars {
                return Err("a literal needs scalar values".into());
            }
        }
        Some(Kind::List(of)) => {
            check_sizes(of.min_length, of.max_length)?;
            check_type(or_empty(of.item.as_deref()), known, depth)?;
        }
        Some(Kind::Tuple(of)) => {
            for item in &of.items {
                check_type(item, known, depth)?;
            }
        }
        Some(Kind::Map(of)) => {
            let key = or_empty(of.key.as_deref());
            if primitives([key], known)? != BTreeSet::from([Primitive::Text]) {
                return Err("map keys are text".into());
            }
            check_sizes(of.min_length, of.max_length)?;
            check_type(key, known, depth)?;
            check_type(or_empty(of.value.as_deref()), known, depth)?;
        }
        Some(Kind::Record(of)) => {
            ordered("fields", of.fields.iter().map(|field| field.name.as_str()))?;
            for field in &of.fields {
                check_type(or_empty(field.r#type.as_ref()), known, depth)?;
            }
        }
        Some(Kind::Union(union)) => {
            alternatives(of, known)?;
            if union.options.len() < 2 {
                return Err("a union needs two options".into());
            }
            for option in &union.options {
                check_type(option, known, depth)?;
            }
        }
    }
    Ok(())
}

fn check_sizes(min: u32, max: Option<u32>) -> Result<(), String> {
    if max.is_some_and(|max| min > max) {
        return Err("no length fits the bounds".into());
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Primitive {
    Text,
    Integer,
    Other,
}

/// What the values of these types can be. A literal counts as text or an integer if all its values
/// are.
fn primitives<'a>(
    types: impl IntoIterator<Item = &'a pb::Type>,
    known: &Types<'a>,
) -> Result<BTreeSet<Primitive>, String> {
    let mut found = BTreeSet::new();
    for of in types {
        for of in alternatives(of, known)? {
            found.insert(match &of.kind {
                Some(Kind::Text(_)) => Primitive::Text,
                Some(Kind::Integer(_)) => Primitive::Integer,
                Some(Kind::Literal(of)) => literal_primitive(of)?,
                _ => Primitive::Other,
            });
        }
    }
    Ok(found)
}

fn literal_primitive(of: &pb::Literal) -> Result<Primitive, String> {
    let mut kinds = BTreeSet::new();
    for value in &of.values {
        kinds.insert(match loads(value)? {
            Value::String(_) => Primitive::Text,
            Value::Number(number) if number.is_i64() => Primitive::Integer,
            _ => Primitive::Other,
        });
    }
    match kinds.len() {
        1 => Ok(kinds.pop_first().unwrap_or(Primitive::Other)),
        _ => Ok(Primitive::Other),
    }
}

/// Check that an identity fits a schema that passed [`check_schema`].
///
/// Every part is always text or always an integer, so different values never share a key. A field
/// must be in every alternative of the target.
pub fn check_identity(id: &pb::Identity, s: &pb::Schema) -> Result<(), String> {
    let known = definitions(s);
    let targets = alternatives(or_empty(s.root.as_ref()), &known)?;
    if id.fields.iter().collect::<BTreeSet<_>>().len() != id.fields.len() {
        return Err("an identity names a field once".into());
    }
    if id.fields.is_empty() {
        return check_part("target", &targets, targets.len(), &known);
    }
    for name in &id.fields {
        let mut found = Vec::new();
        for target in &targets {
            if let Some(Kind::Record(record)) = &target.kind {
                let fields = record.fields.iter().filter(|field| field.name == *name);
                found.extend(fields.map(|field| or_empty(field.r#type.as_ref())));
            }
        }
        check_part(name, &found, targets.len(), &known)?;
    }
    Ok(())
}

fn check_part<'a>(
    name: &str,
    found: &[&'a pb::Type],
    targets: usize,
    known: &Types<'a>,
) -> Result<(), String> {
    let kinds = primitives(found.iter().copied(), known)?;
    let one_kind = kinds.len() == 1 && !kinds.contains(&Primitive::Other);
    if found.len() != targets || !one_kind {
        return Err(format!("an identity needs text or an integer: {name}"));
    }
    Ok(())
}

/// Derive the key of a checked action target. Escape only composite keys, as in JSON Pointer.
pub(crate) fn identify(
    id: &pb::Identity,
    schema: &pb::Schema,
    text: &str,
) -> Result<String, String> {
    identity_key(&id.fields, &decode(schema, text)?)
}

/// Format the key of a checked action target or a proposed target.
pub(crate) fn identity_key(fields: &[String], target: &Value) -> Result<String, String> {
    let part = |value: &Value| match value {
        Value::String(s) if s.is_empty() => Err("a key cannot be empty".to_string()),
        Value::String(s) if s.contains('\0') => Err("a key cannot contain NUL".to_string()),
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) if n.is_i64() => Ok(n.to_string()),
        _ => Err("expected text or an integer in the key".to_string()),
    };
    match fields {
        [] => part(target),
        [name] => part(&target[name]),
        names => {
            let mut key = String::new();
            for name in names {
                if !key.is_empty() {
                    key.push('/');
                }
                key.push_str(&part(&target[name])?.replace('~', "~0").replace('/', "~1"));
            }
            Ok(key)
        }
    }
}
