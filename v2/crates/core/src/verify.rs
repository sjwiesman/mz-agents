//! Cross-message checks usable by SDKs or a runtime embedding the Rust core.
use crate::{Result, identity, strings, text};
use serde_json::Value;

pub fn verify(manifest: &Value, request: &Value, response: &Value) -> Result<Vec<String>> {
    let mut problems = Vec::new();
    let name = text(request, "workflow")?;
    let workflow = manifest["workflows"]
        .as_array()
        .and_then(|w| w.iter().find(|w| w["name"] == name));
    let Some(workflow) = workflow else {
        return Ok(vec![format!("workflow {name} is not in the manifest")]);
    };
    if manifest["code_version"] != request["code_version"] {
        problems.push("code_version mismatch".into());
    }
    let known = |key: &str| {
        request["snapshot"]["values"].get(key).is_some()
            || request["snapshot"]["absent"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v == key))
    };
    if response["status"] == "needs" {
        for key in strings(&response["missing"])? {
            if known(&key) {
                problems.push(format!("needs names known key {key}"));
            }
        }
        return Ok(problems);
    }
    for read in response["reads"].as_array().unwrap_or(&Vec::new()) {
        let key = text(read, "key")?;
        crate::keys::parse(key)?;
        if !known(key) {
            problems.push(format!("read {key} is not in the snapshot"));
        }
    }
    for call in response["calls"].as_array().unwrap_or(&Vec::new()) {
        check_call(&mut problems, manifest, request, workflow, call)?;
    }
    for approval in response["approvals"].as_array().unwrap_or(&Vec::new()) {
        let expected = identity::approval(
            name,
            text(request, "case_id")?,
            approval["scope"].as_str(),
            text(approval, "name")?,
            approval["material"].clone(),
        )?;
        if approval["fingerprint"] != expected {
            problems.push("approval fingerprint mismatch".into());
        }
    }
    for effect in response["effects"].as_array().unwrap_or(&Vec::new()) {
        check_effect(&mut problems, manifest, workflow, effect)?;
    }
    for child in response["children"].as_array().unwrap_or(&Vec::new()) {
        if !allows(workflow, "children", &child["workflow"]) {
            problems.push("undeclared child workflow".into());
        }
    }
    Ok(problems)
}
fn allows(workflow: &Value, group: &str, name: &Value) -> bool {
    workflow["uses"][group]
        .as_array()
        .is_some_and(|a| a.contains(name))
}
fn check_call(
    problems: &mut Vec<String>,
    manifest: &Value,
    request: &Value,
    workflow: &Value,
    call: &Value,
) -> Result<()> {
    let body = &call["request"];
    if body["kind"] == "model" {
        if request["models"].get(text(body, "model")?) != Some(&body["model_version"]) {
            problems.push("model version mismatch".into());
        }
    } else {
        if !allows(workflow, "tools", &body["tool"]) {
            problems.push("undeclared tool".into());
        }
        if manifest["tools"]
            .as_array()
            .and_then(|a| a.iter().find(|t| t["name"] == body["tool"]))
            .is_none_or(|t| t["version"] != body["version"])
        {
            problems.push("tool version mismatch".into());
        }
    }
    let mut fp = identity::call(
        text(request, "workflow")?,
        text(request, "case_id")?,
        call["scope"].as_str(),
        body,
    )?;
    if let Some(key) = call["key"].as_str() {
        if call["digest"] != fp {
            problems.push("keyed call digest mismatch".into());
        }
        fp = identity::keyed_call(
            text(request, "workflow")?,
            text(request, "case_id")?,
            call["scope"].as_str(),
            key,
        )?;
    }
    if call["fingerprint"] != fp {
        problems.push("call fingerprint mismatch".into());
    }
    Ok(())
}
fn check_effect(
    problems: &mut Vec<String>,
    manifest: &Value,
    workflow: &Value,
    effect: &Value,
) -> Result<()> {
    let action = manifest["actions"]
        .as_array()
        .and_then(|a| a.iter().find(|a| a["name"] == effect["action"]));
    let Some(action) = action.filter(|_| allows(workflow, "actions", &effect["action"])) else {
        problems.push("undeclared action".into());
        return Ok(());
    };
    let fields = strings(&action["key"])?;
    if !effect["args"].is_object() || fields.iter().any(|f| effect["args"].get(f).is_none()) {
        problems.push("effect args lack key fields".into());
        return Ok(());
    }
    let key = identity::effect_key(&fields, &effect["args"], effect["compensates"].as_str())?;
    if effect["key"] != key {
        problems.push("effect business key mismatch".into());
    }
    let issue = effect["issue"].as_u64().unwrap_or(0);
    if effect["effect_id"]
        != identity::effect(text(effect, "action")?, &key, &effect["args"], issue)?
    {
        problems.push("effect ID mismatch".into());
    }
    if !action["budget"]["value_limit"].is_null() && !effect["value"].is_number() {
        problems.push("missing effect budget value".into());
    }
    Ok(())
}
