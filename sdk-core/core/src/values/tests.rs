//! The shared fixtures in `tests/contracts`, and the limits that only this implementation has.
use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;

use serde_json::{Value, json};

use super::*;

const VALUES: &str = include_str!("../../../../tests/contracts/values.json");
const IDENTITIES: &str = include_str!("../../../../tests/contracts/identities.json");

fn text(value: &Value) -> String {
    value.as_str().unwrap().to_string()
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| items.iter().map(text).collect())
        .unwrap_or_default()
}

fn types(value: &Value) -> Vec<pb::Type> {
    value
        .as_array()
        .map(|items| items.iter().map(of).collect())
        .unwrap_or_default()
}

fn size(value: &Value) -> Option<u32> {
    value.as_u64().map(|size| size as u32)
}

/// Read a type from the JSON form of protobuf that the fixtures use.
fn of(data: &Value) -> pb::Type {
    let Some((kind, body)) = data.as_object().and_then(|map| map.iter().next()) else {
        return pb::Type { kind: None };
    };
    let (min_length, max_length) = (
        size(&body["min_length"]).unwrap_or(0),
        size(&body["max_length"]),
    );
    let part = |name: &str| body.get(name).map(|data| Box::new(of(data)));
    pb::Type {
        kind: Some(match kind.as_str() {
            "scalar" => Kind::Scalar(Scalar::from_str_name(&text(body)).unwrap() as i32),
            "integer" => Kind::Integer(pb::Integer {
                minimum: body["minimum"].as_i64(),
                maximum: body["maximum"].as_i64(),
            }),
            "text" => Kind::Text(pb::Text {
                min_length,
                max_length,
            }),
            "literal" => Kind::Literal(pb::Literal {
                values: strings(&body["values"]),
            }),
            "list" => Kind::List(Box::new(pb::List {
                item: part("item"),
                min_length,
                max_length,
            })),
            "tuple" => Kind::Tuple(pb::Tuple {
                items: types(&body["items"]),
            }),
            "map" => Kind::Map(Box::new(pb::Map {
                key: part("key"),
                value: part("value"),
                min_length,
                max_length,
            })),
            "record" => Kind::Record(pb::Record {
                fields: named(&body["fields"])
                    .map(|(name, r#type)| pb::Field { name, r#type })
                    .collect(),
            }),
            "union" => Kind::Union(pb::Union {
                options: types(&body["options"]),
            }),
            "ref" => Kind::Ref(text(body)),
            other => panic!("unknown kind {other}"),
        }),
    }
}

fn named(data: &Value) -> impl Iterator<Item = (String, Option<pb::Type>)> {
    let items = data.as_array().into_iter().flatten();
    items.map(|item| (text(&item["name"]), item.get("type").map(of)))
}

fn schema(data: &Value) -> pb::Schema {
    pb::Schema {
        root: data.get("root").map(of),
        definitions: named(&data["definitions"])
            .map(|(name, r#type)| pb::Definition { name, r#type })
            .collect(),
    }
}

#[test]
fn shared_values() {
    let cases: Value = serde_json::from_str(VALUES).unwrap();
    for (name, case) in cases.as_object().unwrap() {
        let of = schema(&case["schema"]);
        check_schema(&of).unwrap_or_else(|error| panic!("{name}: {error}"));
        for text in strings(&case["valid"]) {
            assert_eq!(decode(&of, &text).map(|_| ()), Ok(()), "{name}: {text}");
            assert_eq!(canonical(&text), Ok(text));
        }
        for text in strings(&case["invalid"]) {
            assert!(decode(&of, &text).is_err(), "{name}: accepted {text}");
        }
    }
}

#[test]
fn shared_identities() {
    let cases: Value = serde_json::from_str(IDENTITIES).unwrap();
    let check = |case: &Value| {
        let of = schema(&cases["schemas"][text(&case["schema"])]);
        check_schema(&of).unwrap();
        check_identity(
            &pb::Identity {
                fields: strings(&case["fields"]),
            },
            &of,
        )
    };
    for group in ["valid", "empty"] {
        for case in cases[group].as_array().unwrap() {
            assert_eq!(check(case), Ok(()), "{case}");
            let of = schema(&cases["schemas"][text(&case["schema"])]);
            let id = pb::Identity {
                fields: strings(&case["fields"]),
            };
            let key = identify(&id, &of, &text(&case["target"]));
            if group == "valid" {
                assert_eq!(key, Ok(text(&case["key"])), "{case}");
            } else {
                assert_eq!(key.unwrap_err(), "a key cannot be empty");
            }
        }
    }
    for case in cases["invalid"].as_array().unwrap() {
        assert!(check(case).is_err(), "accepted {case}");
    }
}

#[test]
fn other_spellings_become_canonical() {
    for (given, expected) in [
        (
            r#" { "b" : 1e0, "a" : [ -0, -0.0 ] } "#,
            r#"{"a":[0,-0.0],"b":1.0}"#,
        ),
        (r#""\u00e9\/\u007f\u0001 -0:""#, "\"é/\u{7f}\\u0001 -0:\""),
        ("100000e10", "1000000000000000.0"),
        ("9999999999999998.0", "9999999999999998.0"),
        ("0.00001234", "1.234e-05"),
        ("123.456", "123.456"),
        ("5e-324", "5e-324"),
        ("1.7976931348623157e308", "1.7976931348623157e+308"),
        ("1e-999", "0.0"),
    ] {
        assert_eq!(canonical(given).as_deref(), Ok(expected));
    }
    for bad in [
        r#"{"a":1,"a":1}"#,
        "9223372036854775808",
        "-9223372036854775809",
        "01",
        "\"\\",
        "",
    ] {
        assert!(canonical(bad).is_err(), "accepted {bad}");
    }
}

#[test]
fn decimals_and_timestamps() {
    assert!(is_decimal("-0.01") && !is_decimal("-0") && !is_decimal("-") && !is_decimal("1.2.3"));
    assert!(is_timestamp("2024-02-29T23:59:59Z") && is_timestamp("2000-02-29T00:00:00.000001Z"));
    for bad in [
        "1900-02-29T00:00:00Z",
        "0000-01-01T00:00:00Z",
        "2026-01-01T24:00:00Z",
        "2026-01-01T00:00:60Z",
    ] {
        assert!(!is_timestamp(bad), "accepted {bad}");
    }
}

#[test]
fn invalid_schemas() {
    let text = json!({"text": {}});
    for (data, expected) in [
        (json!({}), "needs a kind"),
        (
            json!({"root": {"scalar": "SCALAR_UNSPECIFIED"}}),
            "unknown scalar",
        ),
        (json!({"root": {"ref": "A"}}), "unknown definition"),
        (
            json!({"root": text, "definitions": [{"name": "A", "type": {"ref": "A"}}]}),
            "refers to itself",
        ),
        (
            json!({"root": text, "definitions": [
                {"name": "A", "type": {"union": {"options": [text, {"ref": "A"}]}}}
            ]}),
            "refers to itself",
        ),
        (
            json!({"root": text, "definitions": [{"name": "A"}]}),
            "needs a kind",
        ),
        (
            json!({"root": text, "definitions": [{"name": "B", "type": text}, {"name": "A", "type": text}]}),
            "sorted",
        ),
        (
            json!({"root": {"integer": {"minimum": 2, "maximum": 1}}}),
            "no integer",
        ),
        (
            json!({"root": {"text": {"min_length": 2, "max_length": 1}}}),
            "no length",
        ),
        (json!({"root": {"literal": {}}}), "scalar values"),
        (
            json!({"root": {"literal": {"values": ["[]"]}}}),
            "scalar values",
        ),
        (
            json!({"root": {"literal": {"values": ["paid"]}}}),
            "invalid JSON",
        ),
        (
            json!({"root": {"map": {"key": {"integer": {}}, "value": text}}}),
            "keys are text",
        ),
        (json!({"root": {"list": {}}}), "needs a kind"),
        (
            json!({"root": {"union": {"options": [text]}}}),
            "two options",
        ),
        (
            json!({"root": {"record": {"fields": [{"name": "a", "type": text}, {"name": "a", "type": text}]}}}),
            "unique",
        ),
    ] {
        let error = check_schema(&schema(&data)).unwrap_err();
        assert!(error.contains(expected), "{data}: {error}");
    }
}

#[test]
fn only_follows_references() {
    let data = schema(&json!({
        "root": {"ref": "A"},
        "definitions": [{"name": "A", "type": {"ref": "B"}}, {"name": "B", "type": {"integer": {}}}]
    }));
    let found = only(data.root.as_ref().unwrap(), &data).unwrap();
    assert!(matches!(found.kind, Some(Kind::Integer(_))));
    let union = of(&json!({"union": {"options": [{"ref": "A"}, {"ref": "B"}]}}));
    assert!(only(&union, &data).is_err());
}

#[test]
fn depth_and_expansion_are_bounded() {
    let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    assert_eq!(canonical(&nested(100)), Ok(nested(100)));
    for depth in [101, 100_000] {
        assert!(canonical(&nested(depth)).is_err());
    }

    let mut deep = of(&json!({"text": {}}));
    for _ in 0..MAX_DEPTH {
        deep = pb::Type {
            kind: Some(Kind::Tuple(pb::Tuple { items: vec![deep] })),
        };
    }
    let deep = pb::Schema {
        root: Some(deep),
        definitions: vec![],
    };
    assert!(check_schema(&deep).unwrap_err().contains("levels"));

    // Each definition doubles the alternatives of the one before.
    let mut doubling = vec![json!({"name": "A00", "type": {"text": {}}})];
    for i in 1..40 {
        let before = json!({"ref": format!("A{:02}", i - 1)});
        doubling.push(
            json!({"name": format!("A{i:02}"), "type": {"union": {"options": [before, before]}}}),
        );
    }
    let doubling = schema(&json!({"root": {"ref": "A39"}, "definitions": doubling}));
    assert!(
        check_schema(&doubling)
            .unwrap_err()
            .contains("alternatives")
    );

    // The schema is small, but a leaf that never matches makes both options of every level fail.
    let list = json!({"list": {"item": {"ref": "A"}}});
    let twice = schema(&json!({
        "root": {"ref": "A"},
        "definitions": [{"name": "A", "type": {"union": {"options": [list, list]}}}]
    }));
    check_schema(&twice).unwrap();
    assert!(decode(&twice, &nested(100)).is_ok());
    let unmatched = format!("{}1{}", "[".repeat(60), "]".repeat(60));
    assert!(decode(&twice, &unmatched).unwrap_err().contains("too long"));
}

#[test]
fn shared_request_keys() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../../../tests/conformance/keys.json")).unwrap();
    for case in cases {
        let input = &case["identity"];
        let fields = strings(&input["by"]["fields"]);
        let action = text(&input["action"]);
        match loads(&text(&input["payload"])).and_then(|target| identity_key(&fields, &target)) {
            Ok(key) => assert_eq!(format!("{action}/{key}"), case["gives"], "{case}"),
            Err(error) => assert_eq!(error, case["error"]["contract"], "{case}"),
        }
    }
}
