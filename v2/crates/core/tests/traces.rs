use mz_agents_core::Invocation;
use serde_json::Value;
fn subset(actual: &Value, expected: &Value) {
    match expected {
        Value::Object(fields) => {
            for (key, value) in fields {
                subset(&actual[key], value);
            }
        }
        Value::Array(items) => {
            assert_eq!(actual.as_array().unwrap().len(), items.len());
            for (a, b) in actual.as_array().unwrap().iter().zip(items) {
                subset(a, b);
            }
        }
        _ => assert_eq!(actual, expected),
    }
}
#[test]
fn all_shared_traces() {
    let traces: Value = serde_json::from_str(include_str!("../../../tests/traces.json")).unwrap();
    for trace in traces.as_array().unwrap() {
        let mut invocation = Invocation::new(
            &trace["request"].to_string(),
            &trace["manifest"].to_string(),
        )
        .unwrap();
        for step in trace["steps"].as_array().unwrap() {
            let result: Value =
                serde_json::from_str(&invocation.dispatch(&step["command"].to_string())).unwrap();
            eprintln!("{}: {}", trace["name"], step["command"]);
            subset(&result, &step["expected"]);
        }
    }
}
