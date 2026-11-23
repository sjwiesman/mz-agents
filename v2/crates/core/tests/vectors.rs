use mz_agents_core::{identity, keys, value};
use serde_json::{Value, json};
fn vectors() -> Value {
    serde_json::from_str(include_str!("../../../../docs/conformance/vectors.json")).unwrap()
}
fn s<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap()
}
#[test]
fn canonical_and_hash_vectors() {
    let v = vectors();
    for c in v["canonical_json"].as_array().unwrap() {
        assert_eq!(value::canonical(&c["value"]).unwrap(), s(c, "canonical"));
    }
    for c in v["not_canonical"].as_array().unwrap() {
        let bad = value::parse(s(c, "json"));
        assert!(
            bad.is_err() || value::canonical(&bad.unwrap()).is_err(),
            "{}",
            c["description"]
        );
    }
    for c in v["identity_hash"].as_array().unwrap() {
        assert_eq!(
            value::hash(s(c, "tag"), c["doc"].clone()).unwrap(),
            s(c, "hash")
        );
    }
}
#[test]
fn call_approval_and_effect_vectors() {
    let v = vectors();
    for field in ["model_call_fingerprint", "tool_call_fingerprint"] {
        for c in v[field].as_array().unwrap() {
            assert_eq!(
                identity::call(
                    s(c, "workflow"),
                    s(c, "case"),
                    c["scope"].as_str(),
                    &c["request"]
                )
                .unwrap(),
                s(c, "fingerprint")
            );
        }
    }
    for c in v["keyed_call_fingerprint"].as_array().unwrap() {
        assert_eq!(
            identity::keyed_call(
                s(c, "workflow"),
                s(c, "case"),
                c["scope"].as_str(),
                s(c, "key")
            )
            .unwrap(),
            s(c, "fingerprint")
        );
    }
    for c in v["approval_fingerprint"].as_array().unwrap() {
        assert_eq!(
            identity::approval(
                s(c, "workflow"),
                s(c, "case"),
                c["scope"].as_str(),
                s(c, "name"),
                c["material"].clone()
            )
            .unwrap(),
            s(c, "fingerprint")
        );
    }
    for c in v["effect"].as_array().unwrap() {
        let fields = c["key_fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        let key = identity::effect_key(&fields, &c["args"], c["compensates"].as_str()).unwrap();
        assert_eq!(key, s(c, "key"));
        assert_eq!(
            identity::effect(
                s(c, "action"),
                &key,
                &c["args"],
                c["issue"].as_u64().unwrap()
            )
            .unwrap(),
            s(c, "effect_id")
        );
    }
    for c in v["step_args_hash"].as_array().unwrap() {
        assert_eq!(
            &value::hash("step", c["args"].clone()).unwrap()[..16],
            s(c, "hash")
        );
    }
    for c in v["each_chain"].as_array().unwrap() {
        let mut chain = value::hash("each_seed", json!([c["input"], c["init"]])).unwrap();
        assert_eq!(chain, s(c, "seed"));
        for (item, want) in c["items"]
            .as_array()
            .unwrap()
            .iter()
            .zip(c["chains"].as_array().unwrap())
        {
            chain = value::hash("each", json!([chain, item])).unwrap();
            assert_eq!(chain, want.as_str().unwrap());
        }
    }
}
#[test]
fn key_vectors() {
    let v = vectors();
    for c in v["keys"].as_array().unwrap() {
        let (prefix, parts) = keys::parse(s(c, "key")).unwrap();
        assert_eq!(
            keys::build(
                &prefix,
                &parts.iter().map(String::as_str).collect::<Vec<_>>()
            )
            .unwrap(),
            s(c, "key")
        );
    }
    for key in v["invalid_keys"].as_array().unwrap() {
        assert!(keys::parse(key.as_str().unwrap()).is_err(), "{key}");
    }
}
#[test]
fn wire_numbers_remain_exact() {
    let text = r#"{"n":0.10000000000000000001,"large":9007199254740993}"#;
    assert_eq!(value::parse(text).unwrap().to_string(), text);
    assert!(value::canonical(&value::parse(text).unwrap()).is_err());
}
