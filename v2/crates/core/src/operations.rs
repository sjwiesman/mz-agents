use crate::{Error, Invocation, Outcome, Result, identity, keys, strings, text, value};
use serde_json::{Value, json};

type Evaluation = std::result::Result<Value, Outcome>;
fn waiting(key: String) -> Outcome {
    Outcome::Waiting { keys: vec![key] }
}
fn timeout(v: &Value) -> bool {
    v["timed_out"] == true
}
fn failed(kind: &str, message: impl Into<String>) -> Outcome {
    Error::new(kind, message).into()
}
pub(crate) fn optional_ms(v: &Value, field: &str) -> Result<Option<u64>> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_u64().map(Some).ok_or_else(|| {
            Error::usage(format!("{field} must be nonnegative integer milliseconds"))
        }),
    }
}
pub(crate) fn row_id(v: &Value) -> Result<String> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(v.to_string()),
        _ => Err(Error::usage("row key must be text, bool, or number")),
    }
}
impl Invocation {
    pub(crate) fn evaluate(&mut self, cmd: Value) -> Outcome {
        match self.operation(&cmd) {
            Ok(value) => Outcome::ready(value),
            Err(outcome) => outcome,
        }
    }
    fn operation(&mut self, c: &Value) -> Evaluation {
        match text(c, "op")? {
            "input" => self.read_input(),
            "undo_plan" => self.undo_plan(),
            "read" => self.read_row(c),
            "events" => self.events(c),
            "model" | "tool" => self.call(c),
            "approval" => self.approval(c),
            "declare_effect" => self.declare_effect(c),
            "await_effect" => self.await_effect(c),
            "child" => self.child(c),
            "sleep" => self.sleep(c),
            "signal" => self.signal(c),
            "until" => self.until(c),
            "keep_open" => self.keep_open(c),
            "log" => {
                self.logs.push(json!({"level":c.get("level").cloned().unwrap_or(json!("info")),"msg":text(c,"msg")?,"fields":c.get("fields").cloned().unwrap_or(json!({}))}));
                Ok(Value::Null)
            }
            "identity" => Ok(json!(value::hash(text(c, "tag")?, c["value"].clone())?)),
            _ => Err(Error::usage("unknown operation").into()),
        }
    }
    fn undo_plan(&mut self) -> Evaluation {
        self.no_check()?;
        let key = keys::build(
            "undoable:",
            &[&self.request.workflow, &self.request.case_id],
        )?;
        let effects = self.read_key(&key)?.unwrap_or(json!([]));
        let effects = effects
            .as_array()
            .ok_or_else(|| Error::usage("invalid undoable list"))?;
        let mut out = Vec::new();
        for effect in effects {
            let action = self.decl("actions", text(effect, "action")?)?;
            let undo = text(&action, "undo")?;
            self.allowed("actions", undo)?;
            out.push(json!({"action":action["name"],"undo":undo,"args":effect["args"],"result":effect["result"],"effect_id":effect["effect_id"]}));
        }
        Ok(json!(out))
    }
    fn read_input(&mut self) -> Evaluation {
        let cases = self.workflow["cases"].clone();
        let value = if !cases.is_null() {
            let mut c = json!({"relation":cases["relation"],"key":self.request.case_id,"fields":cases["columns"]});
            c["op"] = json!("read");
            let value = self.read_row(&c)?;
            if value.is_null() {
                let keys = self.row_keys(&c)?;
                return Err(Outcome::Waiting { keys });
            }
            value
        } else {
            let key = keys::build("input:", &[&self.request.workflow, &self.request.case_id])?;
            self.read_key(&key)?.ok_or_else(|| waiting(key))?
        };
        self.input = value.clone();
        Ok(value)
    }
    fn row_keys(&self, c: &Value) -> Result<Vec<String>> {
        let relation = text(c, "relation")?;
        let decl = self.manifest["views"]
            .as_array()
            .and_then(|a| a.iter().find(|v| v["relation"] == relation))
            .ok_or_else(|| Error::usage(format!("view {relation} is not registered")))?;
        let columns = strings(&decl["columns"])?;
        let fields = if c["fields"].is_null() {
            columns.clone()
        } else {
            strings(&c["fields"])?
        };
        if fields.is_empty() || fields.iter().any(|f| !columns.contains(f)) {
            return Err(Error::usage("read has undeclared or empty fields"));
        }
        let id = if decl["key"].is_null() {
            if !c["key"].is_null() {
                return Err(Error::usage("single-row view takes no key"));
            }
            "_".into()
        } else {
            row_id(&c["key"])?
        };
        fields
            .iter()
            .map(|f| keys::build("row:", &[relation, &id, f]))
            .collect()
    }
    fn read_row(&mut self, c: &Value) -> Evaluation {
        let keys = self.row_keys(c)?;
        let values = self.probe(&keys)?;
        if values.iter().all(Option::is_none) {
            return Ok(Value::Null);
        }
        let mut out = serde_json::Map::new();
        for (key, value) in keys.iter().zip(values) {
            let (_, parts) = keys::parse(key)?;
            out.insert(parts[2].clone(), value.unwrap_or(Value::Null));
        }
        Ok(Value::Object(out))
    }
    fn events(&mut self, c: &Value) -> Evaluation {
        let name = text(c, "name")?;
        let key = match optional_ms(c, "start")? {
            Some(start) => keys::build(
                "events_since:",
                &[
                    &self.request.workflow,
                    &self.request.case_id,
                    name,
                    &start.to_string(),
                ],
            )?,
            None => self.key("events:", name)?,
        };
        Ok(self.read_key(&key)?.unwrap_or(json!([])))
    }
    fn call(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let kind = text(c, "op")?;
        let request = if kind == "model" {
            validate_model(c)?;
            let alias = c["model"].as_str().unwrap_or("default");
            let version = self
                .request
                .models
                .get(alias)
                .ok_or_else(|| Error::usage(format!("unknown model alias {alias}")))?;
            json!({
                "kind": "model", "model": alias, "model_version": version,
                "messages": c["messages"], "output_schema": c["output_schema"],
                "params": c.get("params").cloned().unwrap_or(json!({})), "salt": c["salt"]
            })
        } else {
            let name = text(c, "name")?;
            self.allowed("tools", name)?;
            let decl = self.decl("tools", name)?;
            json!({"kind":"tool","tool":name,"version":decl["version"],"args":c["args"],"fresh_for_ms":optional_ms(c,"fresh_for_ms")?})
        };
        let digest = identity::call(
            &self.request.workflow,
            &self.request.case_id,
            self.scope.as_deref(),
            &request,
        )?;
        let fp = match c["key"].as_str() {
            Some(key) => {
                if key.is_empty() {
                    return Err(Error::usage("empty call key").into());
                }
                identity::keyed_call(
                    &self.request.workflow,
                    &self.request.case_id,
                    self.scope.as_deref(),
                    key,
                )?
            }
            None => digest.clone(),
        };
        let timeout_ms = optional_ms(c, "timeout_ms")?;
        let (awaited, val) = self.lookup(
            keys::build("result:", &[&fp])?,
            format!("call:{fp}"),
            timeout_ms,
        )?;
        let Some(val) = val else {
            self.calls.entry(fp.clone()).or_insert(json!({
                "fingerprint": fp, "kind": kind, "request": request, "key": c["key"],
                "digest": if c["key"].is_null() { Value::Null } else { json!(digest) },
                "scope": self.scope
            }));
            return Err(waiting(awaited));
        };
        if timeout_ms.is_some() && timeout(&val) {
            return Err(failed("ToolTimeoutError", "call timed out"));
        }
        if !c["key"].is_null() && val["digest"] != digest {
            return Err(failed(
                "StepInputChangedError",
                "keyed call request changed",
            ));
        }
        if !val["error"].is_null() {
            return Err(failed(
                if kind == "model" {
                    "ModelError"
                } else {
                    "ToolError"
                },
                val["error"].to_string(),
            ));
        }
        Ok(val["result"].clone())
    }
    fn approval(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let name = text(c, "name")?;
        let material = if c["material"].is_null() {
            c["show"].clone()
        } else {
            if !c["show"].is_object() {
                return Err(Error::usage("approval material requires an object").into());
            }
            let mut material = serde_json::Map::new();
            for field in strings(&c["material"])? {
                material.insert(field.clone(), c["show"][&field].clone());
            }
            Value::Object(material)
        };
        let fp = identity::approval(
            &self.request.workflow,
            &self.request.case_id,
            self.scope.as_deref(),
            name,
            material.clone(),
        )?;
        let slot = format!("{}\0{name}", self.scope.as_deref().unwrap_or(""));
        if self
            .approvals
            .get(&slot)
            .is_some_and(|p| p["fingerprint"] != fp)
        {
            return Err(Error::usage("approval name reused with different material").into());
        }
        self.approvals.insert(slot,json!({"fingerprint":fp,"name":name,"queue":c.get("queue").cloned().unwrap_or(json!("default")),"show":c["show"],"material":material,"scope":self.scope}));
        let timeout_ms = optional_ms(c, "timeout_ms")?;
        let (key, val) = self.lookup(
            keys::build("result:", &[&fp])?,
            self.local(name),
            timeout_ms,
        )?;
        let val = val.ok_or_else(|| waiting(key))?;
        if timeout_ms.is_some() && timeout(&val) {
            return Ok(json!({"outcome":"timed_out"}));
        }
        Ok(val["result"].clone())
    }
    fn declare_effect(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let name = text(c, "action")?;
        self.allowed("actions", name)?;
        let action = self.decl("actions", name)?;
        let normalized = crate::protocol::normalize_defaults(
            &c["args"],
            &action["args_schema"],
            &action["args_schema"],
            &strings(&action["key"])?,
        );
        let args = &normalized;
        if !args.is_object() {
            return Err(Error::usage("effect args must be an object").into());
        }
        let compensates = c["compensates"].as_str();
        if compensates.is_some_and(|id| !keys::fingerprint(id)) {
            return Err(Error::usage("invalid compensation effect ID").into());
        }
        let key = identity::effect_key(&strings(&action["key"])?, args, compensates)?;
        let mut issue = 0;
        if !c["reissue"].is_null() {
            let prior_issue = c["reissue"]["issue"]
                .as_u64()
                .ok_or_else(|| Error::usage("reissue needs issue"))?;
            let prior_id = identity::effect(name, &key, args, prior_issue)?;
            if c["reissue"]["effect_id"] != prior_id {
                return Err(Error::usage("reissue belongs to another effect").into());
            }
            issue = prior_issue
                .checked_add(1)
                .ok_or_else(|| Error::usage("issue overflow"))?;
        }
        let mut id = identity::effect(name, &key, args, issue)?;
        if c["reissue"].is_null() && compensates.is_none() {
            while issue < self.generation {
                let outcome = self.read_key(&keys::build("outcome:", &[&id])?)?;
                if !outcome.is_some_and(|v| v["state"] == "compensated") {
                    break;
                }
                issue += 1;
                id = identity::effect(name, &key, args, issue)?;
            }
        }
        if !action["budget"]["value_limit"].is_null() && !c["value"].is_number() {
            return Err(Error::usage("action requires a budget value").into());
        }
        let mut effect = json!({"effect_id":id,"action":name,"key":key,"args":args,"issue":issue,"value":c["value"],"compensates":compensates,"scope":self.scope});
        if let Some(prior) = self.effects.get(&id) {
            effect = prior.clone();
            effect["scope"] = json!(keys::common_scope(
                prior["scope"].as_str(),
                self.scope.as_deref()
            ));
        }
        self.effects.insert(id.clone(), effect);
        Ok(json!({"effect_id":id,"action":name,"issue":issue}))
    }
    fn await_effect(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let id = text(c, "effect_id")?;
        let timeout_ms = optional_ms(c, "timeout_ms")?;
        let (key, val) = self.lookup(
            keys::build("outcome:", &[id])?,
            format!("confirm:{id}"),
            timeout_ms,
        )?;
        let val = val.ok_or_else(|| waiting(key))?;
        if timeout_ms.is_some() && timeout(&val) {
            return Err(effect_error("EffectTimeoutError", id, "timed_out", c, &val));
        }
        let state = val["state"].as_str().unwrap_or("failed");
        match state {
            "confirmed" => Ok(val["result"].clone()),
            _ => Err(effect_error(
                match state {
                    "compensated" => "EffectUndoneError",
                    "unknown" => "EffectUnknownError",
                    "superseded" => "EffectSupersededError",
                    _ => "EffectFailedError",
                },
                id,
                state,
                c,
                &val,
            )),
        }
    }
    fn child(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let workflow = text(c, "workflow")?;
        self.allowed("children", workflow)?;
        let case = text(c, "case_id")?;
        let key = keys::build("result:case:", &[workflow, case])?;
        let retain = optional_ms(c, "retain_ms")?;
        let mut child = json!({"workflow":workflow,"case_id":case,"input":c["input"],"retain_ms":retain,"scope":self.scope});
        if let Some(prior) = self.children.get(&key) {
            if !identity::equal(&prior["input"], &c["input"]) {
                return Err(Error::usage("child started twice with different input").into());
            }
            child["scope"] = json!(keys::common_scope(
                prior["scope"].as_str(),
                self.scope.as_deref()
            ));
            child["retain_ms"] = json!(match (prior["retain_ms"].as_u64(), retain) {
                (Some(a), Some(b)) => Some(a.max(b)),
                _ => None,
            });
        }
        self.children.insert(key.clone(), child);
        let timeout_ms = optional_ms(c, "timeout_ms")?;
        let race = self.local(&format!(
            "child:{}/{}",
            keys::escape(workflow),
            keys::escape(case)
        ));
        let (key, val) = self.lookup(key, race, timeout_ms)?;
        let val = val.ok_or_else(|| waiting(key))?;
        if timeout_ms.is_some() && timeout(&val) {
            return Err(failed("ChildTimeoutError", "child timed out"));
        }
        if !identity::equal(&val["input"], &c["input"]) {
            return Err(failed("ChildInputMismatchError", "child input changed"));
        }
        if val["status"] == "failed" {
            return Err(failed("ChildFailedError", val["error"].to_string()));
        }
        Ok(val["output"].clone())
    }
    fn sleep(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let key = self.key("after:", &self.local(text(c, "name")?))?;
        let fire_at = match (optional_ms(c, "until_ms")?, optional_ms(c, "duration_ms")?) {
            (Some(until), None) => until,
            (None, Some(duration)) => self.deadline(&key, duration)?,
            _ => return Err(Error::usage("sleep needs exactly one deadline or duration").into()),
        };
        if self
            .read_at_scope(&key, Some(fire_at), None, self.scope.clone())?
            .is_none()
        {
            return Err(waiting(key));
        }
        Ok(Value::Null)
    }
    fn signal(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let name = text(c, "name")?;
        let timeout_ms = optional_ms(c, "timeout_ms")?;
        let (key, val) = self.lookup(
            self.key("events:", name)?,
            self.local(&format!("signal:{name}")),
            timeout_ms,
        )?;
        let val = val.ok_or_else(|| waiting(key))?;
        if timeout_ms.is_some() && timeout(&val) {
            return Err(failed("SignalTimeoutError", "signal timed out"));
        }
        val.as_array()
            .and_then(|a| a.first())
            .cloned()
            .ok_or_else(|| failed("UsageError", "signal payload must be a nonempty array"))
    }
    fn until(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        let mut rows = self.row_keys(c)?;
        self.probe(&rows)?;
        if let Some(duration) = optional_ms(c, "timeout_ms")? {
            let key = self.key(
                "after:",
                &self.local(&format!("until:{}", text(c, "name")?)),
            )?;
            let deadline = self.deadline(&key, duration)?;
            if self
                .read_at_scope(&key, Some(deadline), None, self.scope.clone())?
                .is_some()
            {
                return Ok(Value::Null);
            }
            rows.insert(0, key);
        }
        Err(Outcome::Waiting { keys: rows })
    }
    fn keep_open(&mut self, c: &Value) -> Evaluation {
        self.no_check()?;
        if self.scope.is_some() {
            return Err(Error::usage("keep_open must be at body scope").into());
        }
        match self.sleep(
            &json!({"name":"__keep_open","duration_ms":c["duration_ms"],"until_ms":c["until_ms"]}),
        ) {
            Err(Outcome::Waiting { .. }) => {
                self.open = true;
                Ok(Value::Null)
            }
            other => other,
        }
    }
}
fn effect_error(kind: &str, id: &str, state: &str, c: &Value, value: &Value) -> Outcome {
    let mut e = Error::new(kind, format!("effect {id} is {state}"));
    e.data =
        Some(json!({"effect_id":id,"state":state,"issue":c["issue"],"result":value["result"]}));
    e.into()
}

fn validate_model(command: &Value) -> Result<()> {
    if !command["messages"].is_array() {
        return Err(Error::usage("model messages must be an array"));
    }
    if !command["output_schema"].is_null() && !command["output_schema"].is_object() {
        return Err(Error::usage("model output_schema must be an object"));
    }
    if command.get("params").is_some_and(|p| !p.is_object()) {
        return Err(Error::usage("model params must be an object"));
    }
    if !command["salt"].is_null() && !command["salt"].is_string() {
        return Err(Error::usage("model salt must be a string"));
    }
    Ok(())
}
