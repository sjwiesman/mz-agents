use crate::replay::{Group, Iterations, ScopeFrame};
use crate::{Error, Outcome, Result, keys, text, unique, value};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub protocol: u32,
    pub invocation_id: String,
    pub round: u64,
    pub code_version: String,
    pub workflow: String,
    pub case_id: String,
    #[serde(rename = "reason")]
    pub _reason: String,
    pub read_at: u64,
    pub snapshot: Snapshot,
    #[serde(default)]
    pub timers: IndexMap<String, u64>,
    #[serde(default)]
    pub models: IndexMap<String, String>,
}
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    #[serde(default)]
    pub values: IndexMap<String, Value>,
    #[serde(default)]
    pub absent: Vec<String>,
}
#[derive(Clone, Serialize)]
pub struct Read {
    pub key: String,
    pub fire_at: Option<u64>,
    pub r#ref: Option<String>,
    pub scope: Option<String>,
}

pub struct Invocation {
    pub(crate) request: Request,
    pub(crate) manifest: Value,
    pub(crate) workflow: Value,
    pub(crate) reads: IndexMap<String, Read>,
    pub(crate) calls: IndexMap<String, Value>,
    pub(crate) approvals: IndexMap<String, Value>,
    pub(crate) effects: IndexMap<String, Value>,
    pub(crate) children: IndexMap<String, Value>,
    pub(crate) scopes_done: IndexMap<String, Value>,
    pub(crate) logs: Vec<Value>,
    pub(crate) scope: Option<String>,
    pub(crate) generation: u64,
    pub(crate) frames: Vec<ScopeFrame>,
    pub(crate) groups: IndexMap<u64, Group>,
    pub(crate) iterations: IndexMap<u64, Iterations>,
    pub(crate) names: Vec<String>,
    pub(crate) next_token: u64,
    pub(crate) input: Value,
    pub(crate) open: bool,
    pub(crate) stopped: Option<Outcome>,
    finalized: bool,
}
impl Invocation {
    pub fn new(request_json: &str, manifest_json: &str) -> Result<Self> {
        let request: Request =
            serde_json::from_str(request_json).map_err(|e| Error::usage(e.to_string()))?;
        let manifest = value::parse(manifest_json)?;
        if request.protocol != 1 || manifest["protocol"] != 1 {
            return Err(Error::usage("unsupported protocol"));
        }
        if request.code_version != text(&manifest, "code_version")? {
            return Err(Error::new("VersionMismatch", "code version mismatch"));
        }
        if request.round == 0 || request.invocation_id.is_empty() || request.case_id.is_empty() {
            return Err(Error::usage("invalid invocation metadata"));
        }
        for key in request
            .snapshot
            .values
            .keys()
            .chain(request.snapshot.absent.iter())
        {
            keys::parse(key)?;
        }
        if request
            .snapshot
            .absent
            .iter()
            .any(|k| request.snapshot.values.contains_key(k))
        {
            return Err(Error::usage("snapshot present and absent overlap"));
        }
        for key in request.timers.keys() {
            let (prefix, _) = keys::parse(key)?;
            if !matches!(prefix.as_str(), "after:" | "race:") {
                return Err(Error::usage("timer must name after: or race: key"));
            }
        }
        let workflow = manifest["workflows"]
            .as_array()
            .and_then(|a| a.iter().find(|w| w["name"] == request.workflow))
            .cloned()
            .ok_or_else(|| Error::new("NotFound", "workflow not served"))?;
        Ok(Self {
            request,
            manifest,
            workflow,
            reads: IndexMap::new(),
            calls: IndexMap::new(),
            approvals: IndexMap::new(),
            effects: IndexMap::new(),
            children: IndexMap::new(),
            scopes_done: IndexMap::new(),
            logs: Vec::new(),
            scope: None,
            generation: 0,
            frames: Vec::new(),
            groups: IndexMap::new(),
            iterations: IndexMap::new(),
            names: Vec::new(),
            next_token: 0,
            input: Value::Null,
            open: false,
            stopped: None,
            finalized: false,
        })
    }
    pub(crate) fn token(&mut self) -> u64 {
        self.next_token += 1;
        self.next_token
    }
    pub(crate) fn knows(&self, key: &str) -> bool {
        self.request.snapshot.values.contains_key(key)
            || self.request.snapshot.absent.contains(&key.to_string())
    }
    pub(crate) fn key(&self, prefix: &str, name: &str) -> Result<String> {
        keys::build(
            prefix,
            &[&self.request.workflow, &self.request.case_id, name],
        )
    }
    pub(crate) fn local(&self, name: &str) -> String {
        self.scope
            .as_ref()
            .map_or_else(|| name.into(), |s| format!("{s}/{name}"))
    }
    pub(crate) fn no_check(&self) -> Result<()> {
        if !self.workflow["check"].is_null() {
            Err(Error::usage("checks may only read"))
        } else {
            Ok(())
        }
    }
    pub(crate) fn read_at_scope(
        &mut self,
        key: &str,
        fire_at: Option<u64>,
        reference: Option<String>,
        scope: Option<String>,
    ) -> std::result::Result<Option<Value>, Outcome> {
        if !self.knows(key) {
            return Err(Outcome::Needs {
                keys: vec![key.into()],
            });
        }
        if let Some(prior) = self.reads.get_mut(key) {
            prior.scope = keys::common_scope(prior.scope.as_deref(), scope.as_deref());
        } else {
            self.reads.insert(
                key.into(),
                Read {
                    key: key.into(),
                    fire_at,
                    r#ref: reference,
                    scope,
                },
            );
        }
        Ok(self.request.snapshot.values.get(key).cloned())
    }
    pub(crate) fn read_key(&mut self, key: &str) -> std::result::Result<Option<Value>, Outcome> {
        self.read_at_scope(key, None, None, self.scope.clone())
    }
    pub(crate) fn probe(
        &mut self,
        keys: &[String],
    ) -> std::result::Result<Vec<Option<Value>>, Outcome> {
        let missing: Vec<_> = keys.iter().filter(|k| !self.knows(k)).cloned().collect();
        if !missing.is_empty() {
            return Err(Outcome::Needs {
                keys: unique(missing),
            });
        }
        keys.iter().map(|key| self.read_key(key)).collect()
    }
    pub(crate) fn lookup(
        &mut self,
        key: String,
        race: String,
        timeout: Option<u64>,
    ) -> std::result::Result<(String, Option<Value>), Outcome> {
        let Some(timeout) = timeout else {
            let val = self.read_key(&key)?;
            return Ok((key, val));
        };
        let awaited = self.key("race:", &race).map_err(Outcome::from)?;
        let fire_at = self.deadline(&awaited, timeout).map_err(Outcome::from)?;
        let val = self.read_at_scope(&awaited, Some(fire_at), Some(key), self.scope.clone())?;
        Ok((awaited, val))
    }
    pub(crate) fn deadline(&self, key: &str, duration: u64) -> Result<u64> {
        self.request
            .timers
            .get(key)
            .copied()
            .map(Ok)
            .unwrap_or_else(|| {
                self.request
                    .read_at
                    .checked_add(duration)
                    .ok_or_else(|| Error::usage("deadline overflow"))
            })
    }
    pub(crate) fn decl(&self, group: &str, name: &str) -> Result<Value> {
        self.manifest[group]
            .as_array()
            .and_then(|a| a.iter().find(|v| v["name"] == name))
            .cloned()
            .ok_or_else(|| Error::usage(format!("unknown {group} {name}")))
    }
    pub(crate) fn allowed(&self, group: &str, name: &str) -> Result<()> {
        if self.workflow["uses"][group]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v == name))
        {
            Ok(())
        } else {
            Err(Error::usage(format!("workflow may not use {group} {name}")))
        }
    }
    pub fn dispatch(&mut self, command_json: &str) -> String {
        let outcome = if self.finalized {
            Outcome::from(Error::usage("invocation already finalized"))
        } else {
            value::parse(command_json)
                .and_then(|cmd| self.command(cmd))
                .unwrap_or_else(Outcome::from)
        };
        serde_json::to_string(&outcome).expect("outcome JSON")
    }
    pub(crate) fn command(&mut self, cmd: Value) -> Result<Outcome> {
        let op = text(&cmd, "op")?;
        match op {
            "stop" => {
                let outcome: Outcome = serde_json::from_value(cmd["outcome"].clone())
                    .map_err(|e| Error::usage(e.to_string()))?;
                if !matches!(
                    outcome,
                    Outcome::Needs { .. } | Outcome::Waiting { .. } | Outcome::Failed { .. }
                ) {
                    return Err(Error::usage("invalid terminal outcome"));
                }
                if self.stopped.is_none() {
                    self.stopped = Some(outcome);
                }
                Ok(Outcome::ready(Value::Null))
            }
            "finish" => self.finish(cmd),
            "begin_step" | "complete_step" | "exit_scope" | "begin_group" | "advance_group"
            | "begin_each" | "begin_loop" | "next_iteration" | "close_iteration" => {
                self.replay_command(cmd)
            }
            _ => Ok(self.evaluate(cmd)),
        }
    }
    fn finish(&mut self, cmd: Value) -> Result<Outcome> {
        let outcome = self
            .stopped
            .take()
            .unwrap_or_else(|| Outcome::ready(cmd["output"].clone()));
        let mut response = json!({
            "protocol": 1, "status": "done", "missing": [], "reads": [], "calls": [],
            "approvals": [], "effects": [], "children": [], "output": null,
            "finished": false, "error": null, "logs": [], "suspended_on": [], "scopes_done": []
        });
        match outcome {
            Outcome::Needs { keys } => {
                response["status"] = json!("needs");
                response["missing"] = json!(unique(keys));
            }
            Outcome::Failed { error } => {
                response["status"] = json!("failed");
                response["error"] =
                    json!({"type":error.kind,"message":error.message,"traceback":cmd["traceback"]});
                response["reads"] = json!(self.reads.values().collect::<Vec<_>>());
                response["logs"] = json!(self.logs);
            }
            ready_or_wait => {
                if let Outcome::Waiting { keys } = ready_or_wait {
                    response["status"] = json!("pending");
                    response["suspended_on"] = json!(unique(keys));
                } else if let Outcome::Ready { value } = ready_or_wait {
                    response["output"] = value;
                    response["finished"] = json!(
                        !self.open
                            && ["check", "undo", "revisit"]
                                .iter()
                                .all(|f| self.workflow[f].is_null())
                    );
                } else {
                    return Err(Error::usage("unfinished host operation"));
                }
                response["reads"] = json!(self.reads.values().collect::<Vec<_>>());
                for (field, values) in [
                    ("calls", &self.calls),
                    ("approvals", &self.approvals),
                    ("effects", &self.effects),
                    ("children", &self.children),
                    ("scopes_done", &self.scopes_done),
                ] {
                    response[field] = json!(values.values().collect::<Vec<_>>());
                }
                response["logs"] = json!(self.logs);
            }
        }
        self.finalized = true;
        Ok(Outcome::ready(response))
    }
}
