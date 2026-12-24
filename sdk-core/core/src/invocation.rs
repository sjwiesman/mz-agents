//! The assigned call and everything that it calls, at one timestamp.
//!
//! Each operation stages facts in `batches` and returns the next transfer. `Idle` means that the
//! assigned call has ended. A rejected operation has changed nothing.

use alloc::{collections::VecDeque, string::String, sync::Arc, vec::Vec};

use crate::application::Application;
use crate::batch::Batches;
use crate::proto::mz_workflows::host::{
    AwaitReply, Call, Complete, Idle, Read, Resume, Run, Unwind, closed, output::Transfer, rejected,
};
use crate::proto::mz_workflows_contracts::protocol::{
    End, Fetch, Found, Invoke, Lookup, Reference, Values, end::Outcome, fact::Site, frame::Message,
};
use crate::proto::mz_workflows_contracts::{Function, function::Kind};
use crate::{Error, protocol_error};

/// How many further calls one invocation runs. The engine starts a later invocation at the next one.
const BUDGET: u32 = 128;
const MEMO: usize = 128;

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

/// One call on the stack. What it remembers goes away when it ends.
struct Scope {
    token: i64,
    function: Arc<Function>,
    args: String,
    /// What a repeat of this call cites. The assigned call has none.
    reference: Option<Reference>,
    /// The read ID and the payload of each row.
    reads: Memo<(u32, Option<String>)>,
    calls: Memo<(Reference, String)>,
    /// Whether the callback has to unwind. Nothing else is then valid for it.
    stopped: bool,
}

impl Scope {
    fn resume(&self, value: Option<String>) -> Transfer {
        Transfer::Resume(Resume {
            token: self.token,
            value,
        })
    }

    fn stop(&mut self) -> Transfer {
        self.stopped = true;
        Transfer::Unwind(Unwind { token: self.token })
    }

    fn answer(
        &mut self,
        function: &Function,
        args: String,
        reference: Reference,
        value: String,
    ) -> Transfer {
        let known = (reference, value.clone());
        self.calls.remember(function.name.clone(), args, known);
        self.resume(Some(value))
    }
}

enum Question {
    Row {
        source: String,
        key: String,
    },
    Answer {
        function: Arc<Function>,
        args: String,
    },
}

pub struct Invocation {
    pub batches: Batches,
    /// The last token given out. Tokens go on from here in the next invocation of the session.
    pub last_token: i64,
    stack: Vec<Scope>,
    question: Option<Question>,
    budget: u32,
}

/// The running call. This borrows only the stack, so that the caller can stage facts.
fn top(stack: &mut [Scope]) -> &mut Scope {
    stack.last_mut().expect("an open job has a running call")
}

impl Invocation {
    pub fn new(last_token: i64) -> Self {
        Self {
            batches: Batches::default(),
            last_token,
            stack: Vec::new(),
            question: None,
            budget: BUDGET,
        }
    }

    pub fn start(&mut self, app: &Application, invoke: Invoke) -> Result<Transfer, Error> {
        let function = app
            .functions
            .get(&invoke.r#fn)
            .ok_or_else(|| protocol_error("the assigned function is unknown"))?;
        if matches!(function.kind, Some(Kind::Decision(_))) {
            return Err(Error::Closed(
                closed::Code::UnsupportedJob,
                "decisions are not supported",
            ));
        }
        self.enter(function.clone(), invoke.args, None)
    }

    pub fn is_waiting(&self) -> bool {
        self.question.is_some()
    }

    pub fn read(&mut self, read: Read) -> Result<Transfer, Error> {
        let scope = self.running(read.token)?;
        let function = &scope.function;
        let granted = match read.source.strip_prefix('@') {
            Some(output) => function.outputs.iter().any(|name| name == output),
            None => function.views.contains(&read.source),
        };
        if !granted {
            return Err(not_granted("the function does not declare this source"));
        }
        if let Some((read_id, payload)) = scope.reads.get(&read.source, &read.key) {
            let (reread, transfer) = (Site::Reread(*read_id), scope.resume(payload.clone()));
            self.batches.emit(reread)?;
            return Ok(transfer);
        }
        let fetch = Fetch {
            r#fn: function.name.clone(),
            source: read.source.clone(),
            key: read.key.clone(),
            ..Default::default()
        };
        let question = Question::Row {
            source: read.source,
            key: read.key,
        };
        self.ask(Site::Fetch(fetch), question)
    }

    pub fn call(&mut self, app: &Application, call: Call) -> Result<Transfer, Error> {
        let scope = self.running(call.token)?;
        if !scope.function.calls.contains(&call.r#fn) {
            return Err(not_granted("the function does not declare this compute"));
        }
        if let Some((reference, value)) = scope.calls.get(&call.r#fn, &call.args) {
            let repeat = Site::Repeat(reference.clone());
            let transfer = scope.resume(Some(value.clone()));
            self.batches.emit(repeat)?;
            return Ok(transfer);
        }
        let lookup = Lookup {
            caller: scope.function.name.clone(),
            r#fn: call.r#fn.clone(),
            args: call.args.clone(),
            step: false,
        };
        // Opening the artifact has checked that every call names a function.
        let function = app.functions[&call.r#fn].clone();
        let question = Question::Answer {
            function,
            args: call.args,
        };
        self.ask(Site::Lookup(lookup), question)
    }

    pub fn complete(&mut self, complete: Complete) -> Result<Transfer, Error> {
        self.running(complete.token)?;
        self.end(Outcome::Result(complete.result))
    }

    pub fn unwound(&mut self, token: i64) -> Result<Transfer, Error> {
        if !self.current(token)?.stopped {
            return Err(unexpected("the callback does not have to unwind"));
        }
        self.end(Outcome::Suspended(true))
    }

    /// Take the reply to the open question. Any error closes the session, because the runtime may have
    /// entered a call that the core has not.
    pub fn receive(&mut self, message: Option<Message>) -> Result<Transfer, Error> {
        match (self.question.take(), message) {
            (Some(Question::Row { source, key }), Some(Message::Values(values))) => {
                Ok(self.row(source, key, values))
            }
            (Some(Question::Answer { function, args }), Some(Message::Found(found))) => {
                self.found(function, args, found)
            }
            _ => Err(protocol_error("the reply does not answer the question")),
        }
    }

    fn row(&mut self, source: String, key: String, values: Values) -> Transfer {
        let scope = top(&mut self.stack);
        if values.blocked {
            return scope.stop();
        }
        let known = (values.read_id, values.payload.clone());
        scope.reads.remember(source, key, known);
        scope.resume(values.payload)
    }

    fn found(
        &mut self,
        function: Arc<Function>,
        args: String,
        found: Found,
    ) -> Result<Transfer, Error> {
        if found.sealed {
            return Err(protocol_error("only a frozen call has a sealed answer"));
        }
        // The runtime never sends an empty occurrence.
        let reference = found
            .reference
            .filter(|reference| !reference.occurrence.is_empty())
            .ok_or_else(|| protocol_error("the reply has no call reference"))?;
        if let Some(value) = found.result {
            return Ok(top(&mut self.stack).answer(&function, args, reference, value));
        }
        if self.budget == 0 {
            // The gap ends the call that does not run, so its caller is still on top.
            self.batches.emit(end_of(Outcome::Gap(true)))?;
            return Ok(top(&mut self.stack).stop());
        }
        self.budget -= 1;
        self.enter(function, args, Some(reference))
    }

    fn enter(
        &mut self,
        function: Arc<Function>,
        args: String,
        reference: Option<Reference>,
    ) -> Result<Transfer, Error> {
        let same = |scope: &Scope| scope.function.name == function.name && scope.args == args;
        if self.stack.iter().any(same) {
            return Err(Error::Closed(
                closed::Code::RecursiveCall,
                "a function calls itself with the same arguments",
            ));
        }
        self.last_token += 1;
        let run = Run {
            token: self.last_token,
            r#fn: function.name.clone(),
            args: args.clone(),
        };
        self.stack.push(Scope {
            token: self.last_token,
            function,
            args,
            reference,
            reads: Memo(VecDeque::new()),
            calls: Memo(VecDeque::new()),
            stopped: false,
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
            Some(value) => caller.answer(&ended.function, ended.args, reference, value),
            None => caller.stop(),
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
        let scope = self.stack.last().expect("an open job has a running call");
        if scope.token != token {
            return Err(Error::Rejected(
                rejected::Code::InactiveToken,
                "the callback is not in control",
            ));
        }
        Ok(scope)
    }

    /// The call with this token, if it can still go on.
    fn running(&self, token: i64) -> Result<&Scope, Error> {
        let scope = self.current(token)?;
        if scope.stopped {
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

fn not_granted(message: &'static str) -> Error {
    Error::Rejected(rejected::Code::NotGranted, message)
}

pub fn unexpected(message: &'static str) -> Error {
    Error::Rejected(rejected::Code::UnexpectedInput, message)
}
