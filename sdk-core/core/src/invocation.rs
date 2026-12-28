//! The assigned call and everything that it calls, at one timestamp.
//!
//! Each operation stages facts in `batches` and returns the next transfer. `Idle` means that the
//! assigned call has ended. A rejected operation has changed nothing. `effects` has the operations
//! that ask for actions and observations and wait for them, `tools` holds a tool of an agent to its
//! grants, and `decision` ends a decision.

mod decision;
mod effects;
mod tools;

use alloc::{
    collections::{BTreeMap, VecDeque},
    string::String,
    sync::Arc,
    vec::Vec,
};

use crate::application::Application;
use crate::batch::Batches;
use crate::proto::mz_workflows::host::{
    AwaitReply, Call, Complete, Fail, Idle, Read, Resume, Run, Sleep, Unwind, closed,
    output::Transfer, rejected,
};
use crate::proto::mz_workflows_contracts::protocol::{
    End, Fetch, Found, Invoke, Lookup, Reference, Values, end::Outcome, fact::Site, frame::Message,
};
use crate::proto::mz_workflows_contracts::{Function, function::Kind};
use crate::{Error, inactive, invalid, not_granted, protocol_error, unexpected};
use effects::{Group, Handle, Policy, Then};
use tools::Tool;

/// How many further calls one invocation runs. The engine starts a later invocation at the next one.
const BUDGET: u32 = 128;
const MEMO: usize = 128;
/// In characters.
const MAX_REASON: usize = 1000;

/// The most recent answers by source and key, or by function and arguments. The oldest goes first,
/// and asking for it again is only slower.
struct Memo<V>(VecDeque<((String, String), V)>);

impl<V> Memo<V> {
    fn get(&self, name: &str, key: &str) -> Option<&V> {
        let mut entries = self.0.iter();
        entries
            .find(|((a, b), _)| a == name && b == key)
            .map(|(_, value)| value)
    }

    fn remember(&mut self, name: String, key: String, value: V) {
        if self.0.len() >= MEMO {
            self.0.pop_front();
        }
        self.0.push_back(((name, key), value));
    }
}

/// The question that a call answers.
struct Asked {
    function: Arc<Function>,
    args: String,
    /// Whether the caller keeps the first answer. It goes on only once the engine has sealed that.
    freeze: bool,
}

/// One call on the stack. What it remembers goes away when it ends.
struct Scope {
    token: i64,
    asked: Asked,
    /// What a repeat of this call cites. The assigned call has none.
    reference: Option<Reference>,
    /// The read ID and the payload of each row.
    reads: Memo<(u32, Option<String>)>,
    calls: Memo<(Reference, String)>,
    handles: BTreeMap<i64, Handle>,
    /// The tool that is running, if the call is a step of an agent.
    tool: Option<Tool>,
    /// Whether the callback has seen an unknown outcome. Only then can it pause.
    doubted: bool,
    /// How the call ends if its callback has to unwind. Nothing else is then valid for it.
    stopped: Option<Outcome>,
}

impl Scope {
    fn is_decision(&self) -> bool {
        matches!(self.asked.function.kind, Some(Kind::Decision(_)))
    }

    fn resume(&self, value: Option<String>) -> Transfer {
        Transfer::Resume(Resume {
            token: self.token,
            value,
            ..Default::default()
        })
    }

    fn stop(&mut self, end: Outcome) -> Transfer {
        self.stopped = Some(end);
        Transfer::Unwind(Unwind { token: self.token })
    }

    fn suspend(&mut self) -> Transfer {
        self.stop(Outcome::Suspended(true))
    }

    /// Go on with a row, or with its absence if the callback can do without it. The read that found
    /// nothing has to be the last fact of a call that ends as missing.
    fn row(&mut self, payload: Option<String>, required: bool) -> Transfer {
        if required && payload.is_none() {
            return self.stop(Outcome::Missing(true));
        }
        self.resume(payload)
    }

    /// Go on with a live answer. A frozen one does not count before the engine has sealed it.
    fn answer(&mut self, asked: Asked, reference: Reference, value: String) -> Transfer {
        if asked.freeze {
            return self.stop(Outcome::Step(true));
        }
        let known = (reference, value.clone());
        let name = asked.function.name.clone();
        self.calls.remember(name, asked.args, known);
        self.resume(Some(value))
    }
}

enum Question {
    Row {
        source: String,
        key: String,
        required: bool,
    },
    Answer(Asked),
    Group(Group),
}

pub struct Invocation {
    pub batches: Batches,
    /// The last token given out. Tokens go on from here in the next job of the session.
    pub last_token: i64,
    /// The epoch of the assignment, at which every read happens. It is the only clock.
    read_at_ms: i64,
    stack: Vec<Scope>,
    /// What the runtime has to answer. No callback has control until then.
    question: Option<Question>,
    /// The policy in control, if any. The call on top of the stack waits for it.
    policy: Option<Policy>,
    last_handle: i64,
    budget: u32,
}

/// The running call. This borrows only the stack, so that the caller can stage facts.
fn top(stack: &mut [Scope]) -> &mut Scope {
    stack.last_mut().expect("an open job has a running call")
}

impl Invocation {
    pub fn new(last_token: i64, read_at_ms: i64, call_budget: Option<u32>) -> Self {
        Self {
            batches: Batches::default(),
            last_token,
            read_at_ms,
            stack: Vec::new(),
            question: None,
            policy: None,
            last_handle: 0,
            budget: call_budget.unwrap_or(BUDGET),
        }
    }

    pub fn start(&mut self, app: &Application, invoke: Invoke) -> Result<Transfer, Error> {
        let function = app
            .functions
            .get(&invoke.r#fn)
            .ok_or_else(|| protocol_error("the assigned function is unknown"))?;
        let asked = Asked {
            function: function.clone(),
            args: invoke.args,
            freeze: false,
        };
        self.enter(asked, None)
    }

    pub fn is_waiting(&self) -> bool {
        self.question.is_some()
    }

    pub fn read(&mut self, read: Read) -> Result<Transfer, Error> {
        let scope = self.running(read.token)?;
        let function = scope.grants();
        let granted = match read.source.strip_prefix('@') {
            Some(output) => function.outputs.iter().any(|name| name == output),
            None => function.views.contains(&read.source),
        };
        if !granted {
            return Err(not_granted("the function does not declare this source"));
        }
        if let Some((read_id, payload)) = scope.reads.get(&read.source, &read.key) {
            let (reread, payload) = (Site::Reread(*read_id), payload.clone());
            let transfer = top(&mut self.stack).row(payload, read.required);
            self.batches.emit(reread)?;
            return Ok(transfer);
        }
        let fetch = Fetch {
            r#fn: scope.asked.function.name.clone(),
            source: read.source.clone(),
            key: read.key.clone(),
            ..Default::default()
        };
        let question = Question::Row {
            source: read.source,
            key: read.key,
            required: read.required,
        };
        self.ask(Site::Fetch(fetch), question)
    }

    pub fn call(&mut self, app: &Application, call: Call) -> Result<Transfer, Error> {
        let scope = self.running(call.token)?;
        if !scope.grants().calls.contains(&call.r#fn) {
            return Err(not_granted("the function does not declare this compute"));
        }
        // Opening the artifact has checked that every call names a function.
        let function = app.functions[&call.r#fn].clone();
        if call.freeze {
            if !function.maintain.is_empty() || !function.commit.is_empty() {
                return Err(not_granted("a compute that acts cannot be frozen"));
            }
        } else if let Some((reference, value)) = scope.calls.get(&call.r#fn, &call.args) {
            let repeat = Site::Repeat(reference.clone());
            let transfer = scope.resume(Some(value.clone()));
            self.batches.emit(repeat)?;
            return Ok(transfer);
        }
        let lookup = Lookup {
            caller: scope.asked.function.name.clone(),
            r#fn: call.r#fn,
            args: call.args.clone(),
            step: call.freeze,
        };
        let asked = Asked {
            function,
            args: call.args,
            freeze: call.freeze,
        };
        self.ask(Site::Lookup(lookup), Question::Answer(asked))
    }

    pub fn clock(&self, token: i64) -> Result<Transfer, Error> {
        self.timed(token)?;
        Ok(Transfer::Resume(Resume {
            token,
            read_at_ms: Some(self.read_at_ms),
            ..Default::default()
        }))
    }

    /// Go on if the time has come. Otherwise the call ends, and a job at that time runs it again.
    pub fn sleep(&mut self, sleep: Sleep) -> Result<Transfer, Error> {
        let scope = self.timed(sleep.token)?;
        if self.read_at_ms >= sleep.deadline_ms {
            return Ok(scope.resume(None));
        }
        Ok(top(&mut self.stack).stop(Outcome::DeadlineMs(sleep.deadline_ms)))
    }

    /// The running call, if it can depend on the time. A decision is final, so it cannot.
    fn timed(&self, token: i64) -> Result<&Scope, Error> {
        let scope = self.running(token)?;
        if scope.is_decision() {
            return Err(not_granted("a decision cannot depend on the clock"));
        }
        Ok(scope)
    }

    pub fn complete(&mut self, complete: Complete) -> Result<Transfer, Error> {
        let scope = self.running(complete.token)?;
        if scope.is_decision() {
            return Err(unexpected("a decision ends with a proposal"));
        }
        if scope.tool.is_some() {
            return Err(unexpected("a tool is still running"));
        }
        self.end(Outcome::Result(complete.result))
    }

    /// End a call that an unknown outcome has left. It runs again once somebody settles that.
    pub fn pause(&mut self, token: i64) -> Result<Transfer, Error> {
        if !self.running(token)?.doubted {
            return Err(unexpected("the callback has seen no unknown outcome"));
        }
        self.end(Outcome::Paused(true))
    }

    /// End a call whose code raised an error. A policy runs on behalf of the call that waits for it, so
    /// that call then has to unwind. A decision has already returned when its policy runs.
    pub fn fail(&mut self, fail: Fail) -> Result<Transfer, Error> {
        if fail.reason.is_empty() {
            return Err(invalid("a failure needs a reason"));
        }
        let outcome = Outcome::Failure(fail.reason.chars().take(MAX_REASON).collect());
        match self.policy.take_if(|policy| policy.token == fail.token) {
            Some(Policy {
                then: Then::Decide(_),
                ..
            }) => self.end(outcome),
            Some(_) => Ok(top(&mut self.stack).stop(outcome)),
            None => {
                self.running(fail.token)?;
                self.end(outcome)
            }
        }
    }

    pub fn unwound(&mut self, token: i64) -> Result<Transfer, Error> {
        match self.current(token)?.stopped.clone() {
            Some(outcome) => self.end(outcome),
            None => Err(unexpected("the callback does not have to unwind")),
        }
    }

    /// Take the reply to the open question. Any error closes the session, because the runtime may have
    /// entered a call that the core has not.
    pub fn receive(
        &mut self,
        app: &Application,
        message: Option<Message>,
    ) -> Result<Transfer, Error> {
        match (self.question.take(), message) {
            (
                Some(Question::Row {
                    source,
                    key,
                    required,
                }),
                Some(Message::Values(values)),
            ) => Ok(self.row(source, key, required, values)),
            (Some(Question::Answer(asked)), Some(Message::Found(found))) => {
                self.found(asked, found)
            }
            (Some(Question::Group(group)), Some(Message::Values(values))) => {
                self.answers(app, group, values)
            }
            _ => Err(protocol_error("the reply does not answer the question")),
        }
    }

    fn row(&mut self, source: String, key: String, required: bool, values: Values) -> Transfer {
        let scope = top(&mut self.stack);
        if values.blocked {
            return scope.suspend();
        }
        let known = (values.read_id, values.payload.clone());
        scope.reads.remember(source, key, known);
        scope.row(values.payload, required)
    }

    fn found(&mut self, asked: Asked, found: Found) -> Result<Transfer, Error> {
        if found.sealed {
            // Nothing repeats a sealed answer, so it needs no reference.
            return match found.result {
                Some(value) if asked.freeze => Ok(top(&mut self.stack).resume(Some(value))),
                _ => Err(protocol_error("only a frozen call has a sealed answer")),
            };
        }
        // The runtime never sends an empty occurrence.
        let reference = found
            .reference
            .filter(|reference| !reference.occurrence.is_empty())
            .ok_or_else(|| protocol_error("the reply has no call reference"))?;
        if let Some(value) = found.result {
            return Ok(top(&mut self.stack).answer(asked, reference, value));
        }
        if self.budget == 0 {
            // The gap ends the call that does not run, so its caller is still on top.
            self.batches.emit(end_of(Outcome::Gap(true)))?;
            return Ok(top(&mut self.stack).suspend());
        }
        self.budget -= 1;
        self.enter(asked, Some(reference))
    }

    fn enter(&mut self, asked: Asked, reference: Option<Reference>) -> Result<Transfer, Error> {
        let same = |Scope { asked: other, .. }: &Scope| {
            other.function.name == asked.function.name && other.args == asked.args
        };
        if self.stack.iter().any(same) {
            return Err(Error::Closed(
                closed::Code::RecursiveCall,
                "a function calls itself with the same arguments",
            ));
        }
        self.last_token += 1;
        let run = Run {
            token: self.last_token,
            r#fn: asked.function.name.clone(),
            args: asked.args.clone(),
        };
        self.stack.push(Scope {
            token: self.last_token,
            asked,
            reference,
            reads: Memo(VecDeque::new()),
            calls: Memo(VecDeque::new()),
            handles: BTreeMap::new(),
            tool: None,
            doubted: false,
            stopped: None,
        });
        Ok(Transfer::Run(run))
    }

    /// End the running call. Its caller goes on with the result, or has to stop if there is none.
    fn end(&mut self, outcome: Outcome) -> Result<Transfer, Error> {
        let value = match &outcome {
            Outcome::Result(value) => Some(value.clone()),
            _ => None,
        };
        self.batches.emit(end_of(outcome))?;
        let ended = self.stack.pop().expect("an open job has a running call");
        let Some(reference) = ended.reference else {
            self.batches.flush();
            return Ok(Transfer::Idle(Idle {}));
        };
        let caller = top(&mut self.stack);
        Ok(match value {
            Some(value) => caller.answer(ended.asked, reference, value),
            None => caller.suspend(),
        })
    }

    fn ask(&mut self, site: Site, question: Question) -> Result<Transfer, Error> {
        self.batches.emit(site)?;
        self.batches.flush();
        self.question = Some(question);
        Ok(Transfer::AwaitReply(AwaitReply {}))
    }

    /// The call with this token, which has to be the one in control.
    fn current(&self, token: i64) -> Result<&Scope, Error> {
        if self.is_waiting() {
            return Err(unexpected("the session waits for a reply"));
        }
        match &self.policy {
            Some(policy) if policy.token == token => {
                return Err(unexpected("a policy can only return its rules"));
            }
            Some(_) => return Err(inactive()),
            None => {}
        }
        let scope = self.stack.last().expect("an open job has a running call");
        if scope.token != token {
            return Err(inactive());
        }
        Ok(scope)
    }

    /// The call with this token, if it can still go on.
    fn running(&self, token: i64) -> Result<&Scope, Error> {
        let scope = self.current(token)?;
        if scope.stopped.is_some() {
            return Err(Error::Rejected(
                rejected::Code::Stopped,
                "the callback has to unwind",
            ));
        }
        Ok(scope)
    }
}

fn end_of(outcome: Outcome) -> Site {
    Site::End(End {
        outcome: Some(outcome),
    })
}
