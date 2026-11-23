//! Host handshakes for sealed scopes, ordered groups, and checkpointed iteration.
use crate::operations::optional_ms;
use crate::{Error, Invocation, Outcome, Result, keys, text, unique, value};
use indexmap::IndexMap;
use serde_json::{Value, json};

pub(crate) struct ScopeFrame {
    token: u64,
    scope: String,
    parent: Option<String>,
    parent_generation: u64,
    input: Value,
    timeout: Option<u64>,
}
pub(crate) struct Group {
    first: bool,
    sequence: bool,
    count: usize,
    index: usize,
    values: Vec<Value>,
    missing: Vec<String>,
    waiting: Vec<String>,
    error: Option<Error>,
    frame: Option<u64>,
}
pub(crate) struct Iterations {
    kind: String,
    name: String,
    items: Vec<Value>,
    offset: usize,
    next: usize,
    state: Value,
    seed: String,
    chain: String,
    prev: Option<String>,
    generations: IndexMap<usize, u64>,
    generation: u64,
    stopped: bool,
    open: Option<u64>,
}
fn loop_id(kind: &str, name: &str, generation: u64) -> String {
    format!("{kind}:{}{}", keys::escape(name), suffix(generation))
}
fn suffix(generation: u64) -> String {
    if generation == 0 {
        String::new()
    } else {
        format!("~{generation}")
    }
}
fn each_scope(name: &str, index: usize, generation: u64) -> String {
    format!("{}:{index}", loop_id("each", name, generation))
}
fn outcome(c: &Value) -> Result<Outcome> {
    serde_json::from_value(c["outcome"].clone()).map_err(|e| Error::usage(e.to_string()))
}
impl Invocation {
    pub(crate) fn replay_command(&mut self, c: Value) -> Result<Outcome> {
        match text(&c, "op")? {
            "begin_step" => self.begin_step(&c),
            "complete_step" => self.complete_step(&c),
            "exit_scope" => {
                self.leave(
                    c["token"]
                        .as_u64()
                        .ok_or_else(|| Error::usage("invalid scope token"))?,
                )?;
                Ok(Outcome::ready(Value::Null))
            }
            "begin_group" => self.begin_group(&c),
            "advance_group" => self.advance_group(&c),
            "begin_each" | "begin_loop" => self.begin_iterations(&c),
            "next_iteration" => self.next_iteration(&c),
            "close_iteration" => self.close_iteration(&c),
            _ => Err(Error::usage("unknown replay command")),
        }
    }
    fn enter(&mut self, scope: String, generation: u64, input: Value, timeout: Option<u64>) -> u64 {
        let token = self.token();
        self.frames.push(ScopeFrame {
            token,
            scope: scope.clone(),
            parent: self.scope.clone(),
            parent_generation: self.generation,
            input,
            timeout,
        });
        self.scope = Some(scope);
        self.generation += generation;
        token
    }
    fn leave(&mut self, token: u64) -> Result<ScopeFrame> {
        if self.frames.last().is_none_or(|f| f.token != token) {
            return Err(Error::usage("scope tokens must close in stack order"));
        }
        let frame = self.frames.pop().expect("checked frame");
        self.scope = frame.parent.clone();
        self.generation = frame.parent_generation;
        Ok(frame)
    }
    fn scope_seal(&mut self, scope: &str) -> std::result::Result<Option<Value>, Outcome> {
        let key = self.key("sealed:", scope).map_err(Outcome::from)?;
        self.read_at_scope(&key, None, None, Some(scope.into()))
    }
    fn begin_step(&mut self, c: &Value) -> Result<Outcome> {
        self.no_check()?;
        let name = text(c, "name")?;
        let args = c["args"].clone();
        if !args.is_array() {
            return Err(Error::usage("step args must be an array"));
        }
        let label = if c["key"].is_null() {
            value::hash("step", args.clone())?[..16].into()
        } else {
            crate::operations::row_id(&c["key"])?
        };
        let mut generation = 0;
        loop {
            let segment = format!("step:{name}{}:{}", suffix(generation), keys::escape(&label));
            let scope = self.local(&segment);
            match self.scope_seal(&scope) {
                Err(o) => return Ok(o),
                Ok(Some(val)) if val["status"] == "voided" => generation += 1,
                Ok(Some(val)) => {
                    if !crate::identity::equal(&val["input"], &json!({"args":args})) {
                        return Ok(
                            Error::new("StepInputChangedError", "step arguments changed").into(),
                        );
                    }
                    return Ok(Outcome::ready(val["output"].clone()));
                }
                Ok(None) => {
                    let token = self.enter(
                        scope,
                        generation,
                        json!({"args":args}),
                        optional_ms(c, "timeout_ms")?,
                    );
                    return Ok(Outcome::Execute { token });
                }
            }
        }
    }
    fn complete_step(&mut self, c: &Value) -> Result<Outcome> {
        let token = c["token"]
            .as_u64()
            .ok_or_else(|| Error::usage("invalid scope token"))?;
        let result = outcome(c)?;
        let frame = self.leave(token)?;
        match result {
            Outcome::Ready { value } => {
                self.scopes_done.insert(
                    frame.scope.clone(),
                    json!({"scope":frame.scope,"input":frame.input,"output":value}),
                );
                Ok(Outcome::ready(value))
            }
            Outcome::Waiting { mut keys } if frame.timeout.is_some() => {
                let key = self.key("after:", &format!("{}/timeout", frame.scope))?;
                let deadline = self.deadline(&key, frame.timeout.expect("checked timeout"))?;
                match self.read_at_scope(&key, Some(deadline), None, self.scope.clone()) {
                    Err(o) => Ok(o),
                    Ok(None) => {
                        keys.push(key);
                        Ok(Outcome::Waiting { keys: unique(keys) })
                    }
                    Ok(Some(_)) => Ok(Error::new("ChildTimeoutError", "step timed out").into()),
                }
            }
            other => Ok(other),
        }
    }
    fn begin_group(&mut self, c: &Value) -> Result<Outcome> {
        self.no_check()?;
        let count = c["count"]
            .as_u64()
            .ok_or_else(|| Error::usage("invalid group count"))? as usize;
        let kind = text(c, "kind")?;
        if !matches!(kind, "all" | "first" | "sequence") {
            return Err(Error::usage("unknown group kind"));
        }
        let first = kind == "first";
        let sequence = kind == "sequence";
        if count == 0 {
            return if first {
                Err(Error::usage("first needs at least one wait"))
            } else {
                Ok(Outcome::ready(json!([])))
            };
        }
        let frame = if first {
            let name = text(c, "name")?;
            let mut generation = 0;
            loop {
                let scope = self.local(&format!(
                    "first:{}{}",
                    keys::escape(name),
                    suffix(generation)
                ));
                match self.scope_seal(&scope) {
                    Err(o) => return Ok(o),
                    Ok(Some(val)) if val["status"] == "voided" => generation += 1,
                    Ok(Some(val)) => {
                        let index = val["output"]["index"]
                            .as_u64()
                            .ok_or_else(|| Error::usage("invalid sealed first index"))?;
                        if index >= count as u64 {
                            return Err(Error::usage("sealed first wait index is out of bounds"));
                        }
                        return Ok(Outcome::ready(json!([index, val["output"]["value"]])));
                    }
                    Ok(None) => {
                        let marker = format!("first/{scope}");
                        self.claim(marker)?;
                        break Some(self.enter(scope, generation, Value::Null, None));
                    }
                }
            }
        } else {
            None
        };
        let token = self.token();
        self.groups.insert(
            token,
            Group {
                first,
                sequence,
                count,
                index: 0,
                values: Vec::new(),
                missing: Vec::new(),
                waiting: Vec::new(),
                error: None,
                frame,
            },
        );
        Ok(Outcome::Execute { token })
    }
    fn advance_group(&mut self, c: &Value) -> Result<Outcome> {
        let token = c["token"]
            .as_u64()
            .ok_or_else(|| Error::usage("invalid group token"))?;
        let result = outcome(c)?;
        let mut group = self
            .groups
            .shift_remove(&token)
            .ok_or_else(|| Error::usage("unknown group token"))?;
        let mut finished = false;
        match result {
            Outcome::Ready { value } => {
                if group.first {
                    if group.missing.is_empty() {
                        let frame = self.leave(group.frame.expect("first frame"))?;
                        self.scopes_done.insert(frame.scope.clone(),json!({"scope":frame.scope,"input":null,"output":{"index":group.index,"value":value}}));
                        return Ok(Outcome::ready(json!([group.index, value])));
                    }
                    finished = true;
                }
                group.values.push(value);
            }
            Outcome::Needs { keys } => {
                group.missing.extend(keys);
                group.values.push(Value::Null);
            }
            Outcome::Waiting { keys } => {
                group.waiting.extend(keys);
                group.values.push(Value::Null);
            }
            Outcome::Failed { error } => {
                if group.error.is_none() {
                    group.error = Some(error);
                }
                finished = group.first;
                group.values.push(Value::Null);
            }
            _ => {
                return Err(Error::usage(
                    "group child must finish evaluation before advancing",
                ));
            }
        }
        if group.sequence
            && (!group.missing.is_empty() || !group.waiting.is_empty() || group.error.is_some())
        {
            finished = true;
        }
        group.index += 1;
        if !finished && group.index < group.count {
            let index = group.index;
            self.groups.insert(token, group);
            return Ok(Outcome::Next { index });
        }
        if let Some(frame) = group.frame {
            self.leave(frame)?;
        }
        Ok(if !group.missing.is_empty() {
            Outcome::Needs {
                keys: unique(group.missing),
            }
        } else if group.first && group.error.is_some() {
            group.error.take().expect("checked error").into()
        } else if !group.waiting.is_empty() {
            Outcome::Waiting {
                keys: unique(group.waiting),
            }
        } else if let Some(error) = group.error {
            error.into()
        } else {
            Outcome::ready(json!(group.values))
        })
    }
    fn claim(&mut self, name: String) -> Result<()> {
        if self.names.contains(&name) {
            return Err(Error::usage("named operation reached twice in one round"));
        }
        self.names.push(name);
        Ok(())
    }
    fn begin_iterations(&mut self, c: &Value) -> Result<Outcome> {
        self.no_check()?;
        if self.scope.is_some() {
            return Err(Error::usage("loops must be at body scope"));
        }
        let kind = if c["op"] == "begin_each" {
            "each"
        } else {
            "loop"
        };
        let name = text(c, "name")?;
        self.claim(format!("{kind}/{name}"))?;
        let seed = value::hash("each_seed", json!([self.input, c["init"]]))?;
        let mut it = Iterations {
            kind: kind.into(),
            name: name.into(),
            items: Vec::new(),
            offset: 0,
            next: 0,
            state: c["init"].clone(),
            seed: seed.clone(),
            chain: seed,
            prev: None,
            generations: IndexMap::new(),
            generation: 0,
            stopped: false,
            open: None,
        };
        let result = if kind == "loop" {
            self.restore_loop(&mut it)
        } else {
            self.restore_each(&mut it, c)
        };
        if let Err(o) = result {
            return Ok(o);
        }
        let token = self.token();
        self.iterations.insert(token, it);
        Ok(Outcome::ready(json!({"token":token})))
    }
    fn restore_loop(&mut self, it: &mut Iterations) -> std::result::Result<(), Outcome> {
        loop {
            let key = self
                .key("checkpoint:", &loop_id("loop", &it.name, it.generation))
                .map_err(Outcome::from)?;
            if !self.knows(&key) {
                return Err(Outcome::Needs { keys: vec![key] });
            }
            let val = self.request.snapshot.values.get(&key).cloned();
            if val.as_ref().is_some_and(|v| v["status"] != "done") {
                self.read_at_scope(&key, None, None, None)?;
                it.generation += 1;
                continue;
            }
            if let Some(v) = val {
                if v["input"]["seed"] != it.seed {
                    return Err(Error::new("StepInputChangedError", "loop input changed").into());
                }
                let top = v["index"]
                    .as_u64()
                    .ok_or_else(|| Error::usage("invalid checkpoint index"))?
                    as usize;
                it.next = top + 1;
                it.state = v["output"]["state"].clone();
                it.stopped = v["output"]["stop"] == true;
                it.prev = Some(format!(
                    "{}:{top}",
                    loop_id("loop", &it.name, it.generation)
                ));
            }
            let scope = if it.stopped {
                None
            } else {
                Some(format!(
                    "{}:{}",
                    loop_id("loop", &it.name, it.generation),
                    it.next
                ))
            };
            self.read_at_scope(&key, None, None, scope)?;
            return Ok(());
        }
    }
    fn restore_each(&mut self, it: &mut Iterations, c: &Value) -> std::result::Result<(), Outcome> {
        if let Some(events) = c["events"].as_str() {
            let key = self
                .key("checkpoint:", &loop_id("each", &it.name, 0))
                .map_err(Outcome::from)?;
            if !self.knows(&key) {
                return Err(Outcome::Needs { keys: vec![key] });
            }
            let val = self.request.snapshot.values.get(&key).cloned();
            if val.as_ref().is_none_or(|v| v["status"] == "done") {
                if let Some(ref v) = val {
                    if v["input"]["seed"] != it.seed {
                        return Err(
                            Error::new("StepInputChangedError", "each input changed").into()
                        );
                    }
                    it.next = v["index"]
                        .as_u64()
                        .ok_or_else(|| Error::usage("invalid checkpoint index"))?
                        as usize
                        + 1;
                    it.state = v["output"].clone();
                    it.chain = text(&v["input"], "chain")?.into();
                    it.prev = Some(each_scope(&it.name, it.next - 1, 0));
                }
                self.read_at_scope(&key, None, None, Some(each_scope(&it.name, it.next, 0)))?;
                let key = keys::build(
                    "events_since:",
                    &[
                        &self.request.workflow,
                        &self.request.case_id,
                        events,
                        &it.next.to_string(),
                    ],
                )?;
                let tail = self.read_key(&key)?.unwrap_or(json!([]));
                it.items = tail
                    .as_array()
                    .cloned()
                    .ok_or_else(|| Error::usage("events must be an array"))?;
                it.offset = it.next;
                return Ok(());
            }
            let key = self.key("events:", events)?;
            let items = self.read_key(&key)?.unwrap_or(json!([]));
            it.items = items
                .as_array()
                .cloned()
                .ok_or_else(|| Error::usage("events must be an array"))?;
        } else {
            it.items = c["items"]
                .as_array()
                .cloned()
                .ok_or_else(|| Error::usage("each needs items"))?;
        }
        let mut chain = it.seed.clone();
        let mut chains = Vec::new();
        for item in &it.items {
            chain = value::hash("each", json!([chain, item]))?;
            chains.push(chain.clone());
        }
        let mut missing = Vec::new();
        let mut newest = None;
        for index in (0..it.items.len()).rev() {
            let mut generation = 0;
            let val = loop {
                let scope = each_scope(&it.name, index, generation);
                let key = self.key("sealed:", &scope)?;
                if !self.knows(&key) {
                    missing.push(key);
                    break None;
                }
                let val = self.read_at_scope(&key, None, None, Some(scope))?;
                if val.as_ref().is_none_or(|v| v["status"] != "voided") {
                    break val;
                }
                generation += 1;
            };
            it.generations.insert(index, generation);
            if let Some(val) = val {
                newest = Some((index, val));
                break;
            }
        }
        if !missing.is_empty() {
            return Err(Outcome::Needs { keys: missing });
        }
        if let Some((index, val)) = newest {
            if val["input"]["chain"] != chains[index] {
                return Err(Error::new("StepInputChangedError", "each items changed").into());
            }
            it.next = index + 1;
            it.state = val["output"].clone();
            it.prev = Some(each_scope(&it.name, index, it.generations[&index]));
            it.chain = chains[index].clone();
        }
        Ok(())
    }
    fn next_iteration(&mut self, c: &Value) -> Result<Outcome> {
        let token = c["token"]
            .as_u64()
            .ok_or_else(|| Error::usage("invalid iteration token"))?;
        let mut it = self
            .iterations
            .shift_remove(&token)
            .ok_or_else(|| Error::usage("unknown iteration token"))?;
        if it.open.is_some() {
            self.iterations.insert(token, it);
            return Err(Error::usage("close the previous iteration first"));
        }
        let end = it.stopped || (it.kind == "each" && it.next >= it.offset + it.items.len());
        let value = if end {
            json!({"done":true,"state":it.state})
        } else {
            let generation = if it.kind == "each" {
                *it.generations.get(&it.next).unwrap_or(&0)
            } else {
                it.generation
            };
            let scope = format!("{}:{}", loop_id(&it.kind, &it.name, generation), it.next);
            let item = if it.kind == "each" {
                it.items[it.next - it.offset].clone()
            } else {
                Value::Null
            };
            let input = if it.kind == "each" {
                it.chain = value::hash("each", json!([it.chain, item]))?;
                json!({"chain":it.chain,"prev":it.prev,"seed":it.seed})
            } else {
                json!({"seed":it.seed,"prev":it.prev})
            };
            let frame = self.enter(scope, generation, input, None);
            it.open = Some(frame);
            json!({"done":false,"item":item,"index":it.next,"state":it.state})
        };
        self.iterations.insert(token, it);
        Ok(Outcome::ready(value))
    }
    fn close_iteration(&mut self, c: &Value) -> Result<Outcome> {
        let token = c["token"]
            .as_u64()
            .ok_or_else(|| Error::usage("invalid iteration token"))?;
        let mut it = self
            .iterations
            .shift_remove(&token)
            .ok_or_else(|| Error::usage("unknown iteration token"))?;
        let frame_token = it
            .open
            .take()
            .ok_or_else(|| Error::usage("iteration not open"))?;
        if it.kind == "each" && c["stop"] == true {
            return Err(Error::usage("stop only applies to loop"));
        }
        let frame = self.leave(frame_token)?;
        let output = if it.kind == "each" {
            c["state"].clone()
        } else {
            json!({"state":c["state"],"stop":c["stop"] == true})
        };
        self.scopes_done.insert(
            frame.scope.clone(),
            json!({"scope":frame.scope,"input":frame.input,"output":output}),
        );
        it.state = c["state"].clone();
        it.prev = Some(frame.scope);
        it.next += 1;
        it.stopped = c["stop"] == true;
        self.iterations.insert(token, it);
        Ok(Outcome::ready(Value::Null))
    }
}
