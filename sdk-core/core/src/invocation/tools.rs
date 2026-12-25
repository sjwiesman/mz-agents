//! Hold a tool of an agent to its own grants, and make each request of a run once.
//!
//! The step that runs a tool has the grants of every tool. While a tool runs, only its own count:
//!
//! ```text
//! enter_tool(1, pay, {})              Resume(1)
//! declare(1, "refund", target)        Resume(1, handle 1)
//! declare(1, "refund", target)        Resume(1, handle 1), and no second fact
//! leave_tool(1)                       AwaitReply, because nobody has waited for handle 1
//! frame(Values)                       Resume(1, left {"refund/o1": ...}), with the grants of the step
//! ```
//!
//! The host keeps the effects with the run and passes them to its next tool.
//!
//! For a generated agent step the artifact lists the grants of each tool. The host names the tool, and
//! the grants in the artifact count. They include `climb$range` for a tool that calls the loop `climb`.

use alloc::{
    collections::BTreeMap,
    format,
    string::{String, ToString},
    vec::Vec,
};

use prost::Message as _;
use serde::Deserialize as _;

use super::effects::MAX_GROUP;
use super::{Invocation, Scope, top};
use crate::application::Application;
use crate::proto::mz_workflows::host::{
    Answer, EnterTool, Left, Remembered, Resume, answer, output::Transfer,
};
use crate::proto::mz_workflows_contracts::Function;
use crate::proto::mz_workflows_contracts::protocol::{Declaration, answer::Terminal};
use crate::{Error, invalid, not_granted, unexpected, values};

/// What makes two requests for a key equal.
#[derive(PartialEq, Eq)]
pub(super) struct Terms {
    kind: String,
    target: String,
    promote_after_ms: Option<i64>,
}

impl Terms {
    pub fn of(declaration: &Declaration) -> Self {
        Self {
            kind: declaration.kind.clone(),
            target: declaration.payload.clone(),
            promote_after_ms: declaration.promote_after_ms,
        }
    }
}

/// Something that the run asked for. It has an answer, a handle of this tool or both.
struct Effect {
    terms: Terms,
    answer: Option<Terminal>,
    handle: Option<i64>,
}

/// An equal request that the run has made before.
pub(super) enum Known {
    Handle(i64),
    /// An earlier tool made it, so this one has no handle for it yet.
    Answer(Terminal),
}

/// A running tool.
///
/// One run can ask for each key once, because the engine keeps one target for each. The same request
/// again gets the first answer. Any other request for a used key is declined.
///
/// While an outcome is unknown, the run cannot commit the same action under another key. A rule could
/// refuse that for good, and a model tries it whatever its instructions say. Settling the outcome
/// resumes the run from the first request, so the second can then go ahead.
pub(super) struct Tool {
    grants: Function,
    /// By the action and the key of the target. The name of an action has no slash.
    effects: BTreeMap<String, Effect>,
    /// The key behind each handle of this tool, in the order of the requests.
    handles: BTreeMap<i64, String>,
}

impl Tool {
    /// The equal request that the run has made before. None means that it can make this one.
    pub fn find(&self, key: &str, asked: &Terms) -> Result<Option<Known>, Error> {
        if let Some(effect) = self.effects.get(key) {
            if effect.terms != *asked {
                return Err(Error::Declined(format!(
                    "This run already asked for {key} with other terms. It cannot change or repeat that."
                )));
            }
            let answer = || effect.answer.clone().map(Known::Answer);
            return Ok(effect.handle.map(Known::Handle).or_else(answer));
        }
        if asked.kind == "commit" {
            let action = key.split_inclusive('/').next().unwrap_or(key);
            let doubt = self
                .effects
                .range(action.to_string()..)
                .take_while(|(other, _)| other.starts_with(action))
                .find(|(_, effect)| matches!(effect.answer, Some(Terminal::Unknown(_))));
            if let Some((other, _)) = doubt {
                return Err(Error::Declined(format!(
                    "Not attempted. Nobody knows yet whether {other} happened. Say that in your answer."
                )));
            }
        }
        Ok(None)
    }

    /// Remember a new request.
    pub fn made(&mut self, key: String, terms: Terms, handle: i64) {
        self.handles.insert(handle, key.clone());
        let effect = Effect {
            terms,
            answer: None,
            handle: Some(handle),
        };
        self.effects.insert(key, effect);
    }

    /// Give this tool a handle for the answer of an earlier one.
    pub fn recalled(&mut self, key: String, handle: i64) {
        if let Some(effect) = self.effects.get_mut(&key) {
            effect.handle = Some(handle);
            self.handles.insert(handle, key);
        }
    }

    /// Remember an answer, if the request is one of this tool.
    pub fn answered(&mut self, handle: i64, answer: &Terminal) {
        let key = self.handles.get(&handle);
        if let Some(effect) = key.and_then(|key| self.effects.get_mut(key)) {
            effect.answer = Some(answer.clone());
        }
    }
}

impl Scope {
    /// The declarations that count now. A running tool has only its own.
    pub(super) fn grants(&self) -> &Function {
        self.tool
            .as_ref()
            .map_or(&*self.asked.function, |tool| &tool.grants)
    }
}

impl Invocation {
    /// Hold the call to the grants of one tool. The effects are what the run has asked for so far.
    pub fn enter_tool(&mut self, app: &Application, enter: EnterTool) -> Result<Transfer, Error> {
        let scope = self.running(enter.token)?;
        if scope.tool.is_some() {
            return Err(unexpected("a tool is already running"));
        }
        if scope.is_decision() {
            return Err(not_granted("a decision has no tools"));
        }
        let grants = Function::decode(enter.function.as_slice())
            .map_err(|_| invalid("the tool is not a function"))?;
        let step = &scope.asked.function;
        let grants = match registered(step, &grants.name)? {
            Some(tool) => {
                check_grants(app, step, &tool)?;
                check_grants(app, &tool, &grants)?;
                tool
            }
            None => {
                check_grants(app, step, &grants)?;
                grants
            }
        };
        let effects = enter.effects.into_iter();
        let effects = effects
            .map(|(key, known)| Some((key, remembered(known)?)))
            .collect::<Option<_>>()
            .ok_or_else(|| invalid("an effect of the run needs a kind and an answer"))?;

        let scope = top(&mut self.stack);
        scope.tool = Some(Tool {
            grants,
            effects,
            handles: BTreeMap::new(),
        });
        Ok(scope.resume(None))
    }

    /// End the tool once all that it asked for has an answer, so that later tools know how it went.
    pub fn leave_tool(&mut self, app: &Application, token: i64) -> Result<Transfer, Error> {
        let scope = self.running(token)?;
        let tool = scope
            .tool
            .as_ref()
            .ok_or_else(|| unexpected("no tool is running"))?;
        // A tool can have more requests than one group. The answers of each group lead back here.
        let open = tool.handles.keys().copied();
        let open = open.filter(|number| scope.handles[number].answer.is_none());
        let mut group = scope.group(open.take(MAX_GROUP).collect())?;
        group.leaves = true;
        if group.is_answered() {
            return Ok(top(&mut self.stack).left());
        }
        self.ask_group(app, group)
    }
}

impl Scope {
    /// Give the call its own grants back and report every effect of the run.
    ///
    /// The first refusal and the first unknown outcome that no wait has reported come separately.
    fn left(&mut self) -> Transfer {
        let mut left = Left::default();
        let tool = self.tool.take().expect("a tool is running");
        for number in tool.handles.keys() {
            let handle = &self.handles[number];
            if handle.seen {
                continue;
            }
            match handle.answer.as_ref().map(|answer| &answer.terminal) {
                Some(Terminal::Refusal(reason)) if left.refusal.is_none() => {
                    left.refusal = Some(reason.clone());
                }
                Some(Terminal::Unknown(reason)) if left.unknown.is_none() => {
                    left.unknown = Some(reason.clone());
                }
                _ => {}
            }
        }
        let effects = tool.effects.into_iter();
        left.effects = effects
            .map(|(key, effect)| {
                let known = Remembered {
                    kind: effect.terms.kind,
                    target: effect.terms.target,
                    promote_after_ms: effect.terms.promote_after_ms,
                    // Only the call that made a commit can reverse it, so the run does not keep that.
                    answer: effect.answer.map(|answer| to_host(answer, false)),
                };
                (key, known)
            })
            .collect();
        Transfer::Resume(Resume {
            token: self.token,
            left: Some(left),
            ..Default::default()
        })
    }
}

/// The grants that the artifact lists for a tool of a generated agent step, with the ranges of its loops.
///
/// None means that the step is not generated, so only the grants of its function bound the tool.
fn registered(step: &Function, name: &str) -> Result<Option<Function>, Error> {
    if step.settings.is_empty() {
        return Ok(None);
    }
    let settings = values::parse(&step.settings)
        .map_err(|_| invalid("the settings of the step are not JSON"))?;
    // The body is null for a loop. For an agent, `generated` puts the grants by tool at this place.
    let Some(tools) = settings["body"][5].as_object() else {
        return Ok(None);
    };
    let tool = tools
        .get(name)
        .ok_or_else(|| not_granted("the agent does not declare this tool"))?;
    let list = |grant: &str| {
        Vec::<String>::deserialize(&tool[grant])
            .map_err(|_| invalid("the settings of the step have no valid grants for the tool"))
    };
    Ok(Some(Function {
        name: name.into(),
        views: list("views")?,
        outputs: list("outputs")?,
        calls: list("calls")?,
        observes: list("observes")?,
        maintain: list("maintain")?,
        commit: list("commit")?,
        ..Default::default()
    }))
}

/// A tool has no more than its step has, and it lists every action of what it calls.
fn check_grants(app: &Application, step: &Function, tool: &Function) -> Result<(), Error> {
    let covers = |has: &[String], needs: &[String]| needs.iter().all(|name| has.contains(name));
    if !(covers(&step.views, &tool.views)
        && covers(&step.outputs, &tool.outputs)
        && covers(&step.calls, &tool.calls)
        && covers(&step.observes, &tool.observes)
        && covers(&step.maintain, &tool.maintain)
        && covers(&step.commit, &tool.commit))
    {
        return Err(not_granted(
            "a tool cannot have a grant that its function does not have",
        ));
    }
    // The step has these calls, so opening the artifact has checked that each names a function.
    let lists = |name: &String| {
        let called = &app.functions[name];
        covers(&tool.maintain, &called.maintain) && covers(&tool.commit, &called.commit)
    };
    if !tool.calls.iter().all(lists) {
        return Err(not_granted("a tool must list the actions of what it calls"));
    }
    Ok(())
}

fn remembered(known: Remembered) -> Option<Effect> {
    if !matches!(known.kind.as_str(), "maintain" | "commit") {
        return None;
    }
    let answer = match known.answer?.terminal? {
        answer::Terminal::Result(value) => Terminal::Result(value),
        answer::Terminal::Refusal(reason) => Terminal::Refusal(reason),
        answer::Terminal::Unknown(reason) => Terminal::Unknown(reason),
    };
    Some(Effect {
        terms: Terms {
            kind: known.kind,
            target: known.target,
            promote_after_ms: known.promote_after_ms,
        },
        answer: Some(answer),
        handle: None,
    })
}

pub(super) fn to_host(terminal: Terminal, acquired: bool) -> Answer {
    let terminal = match terminal {
        Terminal::Result(value) => answer::Terminal::Result(value),
        Terminal::Refusal(reason) => answer::Terminal::Refusal(reason),
        Terminal::Unknown(reason) => answer::Terminal::Unknown(reason),
    };
    Answer {
        terminal: Some(terminal),
        acquired,
    }
}
