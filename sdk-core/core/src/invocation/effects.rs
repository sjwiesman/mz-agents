//! Ask for actions and observations, run their policies and wait for the answers.
//!
//! A handle stands for one request. Only the call that made it can use it, and no number is given out
//! twice in an invocation. A declaration goes on the fact stream at once. An observation is asked by
//! the first wait that needs it:
//!
//! ```text
//! declare(1, "book", ...)       Resume(1, handle 1)     or RunPolicy(2, "book") first
//! observe(1, "rate", ...)       Resume(1, handle 2)
//! wait(1, [1, 2])               AwaitReply              or RunPolicy(3, "rate") first
//! frame(Values)                 Resume(1, results)      or Unwind(1) if any answer is missing
//! ```

use alloc::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    string::String,
    vec::Vec,
};

use prost::Message as _;

use super::{Invocation, Question, Scope, top};
use crate::application::{Application, MAX_NUMBER};
use crate::proto::mz_workflows::host::{
    Declare, ObserveRequest, PolicyResult, Resume, RunPolicy, Wait, closed, output::Transfer,
};
use crate::proto::mz_workflows_contracts::protocol::{
    Declaration, Fetch, Final, Query, Values, answer::Terminal, end::Outcome, fact::Site,
};
use crate::proto::mz_workflows_contracts::{Rules, action::Kind};
use crate::{Error, inactive, invalid, not_granted, protocol_error, rules, unexpected, values};

/// The runtime accepts no larger group.
const MAX_GROUP: usize = 4096;
/// An observation takes no space on the fact stream, so the limit on facts does not bound these.
const MAX_HANDLES: i64 = 1 << 18;

/// What a handle stands for. Equal requests share one answer within a wait.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Request {
    /// The ordinal of the declaration.
    Declaration(u32),
    /// The name and the arguments of an observable.
    Observation(String, String),
}

pub(super) struct Handle {
    request: Request,
    /// Known once a wait has returned it.
    answer: Option<Terminal>,
}

/// The handles of one wait, and each distinct answer that they still need.
#[derive(Default)]
pub(super) struct Group {
    handles: Vec<i64>,
    declarations: Vec<u32>,
    /// The observations that are not in `queries` yet, because their policies come first.
    observations: VecDeque<(String, String)>,
    queries: Vec<Query>,
}

/// A policy that runs for the call on top of the stack, and the request that needs its rules.
pub(super) struct Policy {
    pub token: i64,
    then: Then,
}

pub(super) enum Then {
    Declare(Declaration),
    Ask(Group, Query),
    Decide(Final),
}

impl Scope {
    /// Report the answers in the order of the handles, or the first failure.
    fn outcome(&mut self, handles: &[i64]) -> Transfer {
        let mut results = Vec::new();
        let mut resume = Resume {
            token: self.token,
            ..Default::default()
        };
        for number in handles {
            let handle = &self.handles[number];
            match handle.answer.clone().expect("every handle has an answer") {
                Terminal::Result(value) => results.push(value),
                Terminal::Refusal(reason) => {
                    resume.refusal = Some(reason);
                    resume.observation_failed = matches!(handle.request, Request::Observation(..));
                    return Transfer::Resume(resume);
                }
                Terminal::Unknown(reason) => {
                    self.doubted = true;
                    resume.unknown = Some(reason);
                    return Transfer::Resume(resume);
                }
            }
        }
        resume.results = results;
        Transfer::Resume(resume)
    }
}

impl Invocation {
    /// Hold or commit a target. The provider runs in a job of its own.
    pub fn declare(&mut self, app: &Application, declare: Declare) -> Result<Transfer, Error> {
        let function = &self.running(declare.token)?.asked.function;
        let commits = function.commit.contains(&declare.action);
        let granted = if declare.maintain {
            function.maintain.contains(&declare.action)
        } else {
            commits
        };
        if !granted {
            return Err(not_granted("the function does not declare this action"));
        }
        if let Some(delay) = declare.promote_after_ms {
            if !(declare.maintain && commits) {
                return Err(not_granted("only a hold that can commit has a promotion"));
            }
            if !(1..=MAX_NUMBER).contains(&delay) {
                return Err(invalid("a promotion needs a positive delay"));
            }
        }
        let action = app
            .action(&declare.action)
            .ok_or_else(|| not_granted("the action is unknown"))?;
        let has_policy = match &action.kind {
            Some(Kind::Provider(provider)) => provider.rules.is_some(),
            Some(Kind::Allocation(allocation)) => allocation.rules.is_some(),
            // The runtime derives the target of a reversal from the commit it reverses.
            Some(Kind::Inverse(_)) | None => {
                return Err(not_granted("a function cannot ask for a reversal directly"));
            }
        };
        let identity = action.identity.as_ref().zip(action.target.as_ref());
        identity
            .and_then(|(by, schema)| values::identify(by, schema, &declare.target).ok())
            .ok_or_else(|| invalid("the target does not match the action"))?;

        let kind = if declare.maintain {
            "maintain"
        } else {
            "commit"
        };
        let declaration = Declaration {
            action: declare.action,
            payload: declare.target,
            kind: kind.into(),
            promote_after_ms: declare.promote_after_ms,
            rules: None,
        };
        if !has_policy {
            return self.stage(declaration);
        }
        let (name, payload) = (declaration.action.clone(), declaration.payload.clone());
        Ok(self.run_policy(name, payload, Then::Declare(declaration)))
    }

    /// Nothing is asked before a wait.
    pub fn observe(
        &mut self,
        app: &Application,
        request: ObserveRequest,
    ) -> Result<Transfer, Error> {
        let function = &self.running(request.token)?.asked.function;
        if !function.observes.contains(&request.name) {
            return Err(not_granted("the function does not declare this observable"));
        }
        app.observable(&request.name)
            .and_then(|observable| observable.args.as_ref())
            .and_then(|schema| values::decode(schema, &request.args).ok())
            .ok_or_else(|| invalid("the arguments do not match the observable"))?;
        self.handle(Request::Observation(request.name, request.args))
    }

    /// Wait for all handles together. Each distinct answer is asked for once.
    pub fn wait(&mut self, app: &Application, wait: Wait) -> Result<Transfer, Error> {
        let scope = self.running(wait.token)?;
        if wait.handles.len() > MAX_GROUP {
            return Err(invalid("a wait has too many handles"));
        }
        let mut group = Group::default();
        let mut asked = BTreeSet::new();
        for number in &wait.handles {
            let handle = scope
                .handles
                .get(number)
                .ok_or_else(|| invalid("the handle does not belong to this callback"))?;
            if handle.answer.is_some() || !asked.insert(&handle.request) {
                continue;
            }
            match &handle.request {
                Request::Declaration(ordinal) => group.declarations.push(*ordinal),
                Request::Observation(name, args) => {
                    group.observations.push_back((name.clone(), args.clone()));
                }
            }
        }
        if asked.is_empty() {
            return Ok(top(&mut self.stack).outcome(&wait.handles));
        }
        group.handles = wait.handles;
        self.ask_group(app, group)
    }

    /// Take the rules of the policy in control. After a rejection the policy can still answer.
    pub fn policy_result(
        &mut self,
        app: &Application,
        result: PolicyResult,
    ) -> Result<Transfer, Error> {
        let Some(policy) = &self.policy else {
            self.current(result.token)?;
            return Err(unexpected("the callback is not a policy"));
        };
        if policy.token != result.token {
            return Err(inactive());
        }
        let rules = normalized(app, &result.rules)
            .ok_or_else(|| invalid("the policy returned invalid rules"))?;
        match self.policy.take().expect("a policy has control").then {
            Then::Declare(mut declaration) => {
                declaration.rules = Some(rules);
                self.stage(declaration)
            }
            Then::Ask(mut group, mut query) => {
                query.rules = Some(rules);
                group.queries.push(query);
                self.ask_group(app, group)
            }
            Then::Decide(mut proposal) => {
                proposal.rules = Some(rules);
                self.end(Outcome::Final(proposal))
            }
        }
    }

    /// The members of a group are answered together. If one is missing, none of the others counts.
    pub(super) fn answers(&mut self, group: Group, values: Values) -> Result<Transfer, Error> {
        if values.answers.len() != group.declarations.len()
            || values.observations.len() != group.queries.len()
        {
            return Err(protocol_error(
                "the reply has not one answer for each member",
            ));
        }
        let declared = group.declarations.into_iter().map(Request::Declaration);
        let queries = group.queries.into_iter();
        let observed = queries.map(|query| Request::Observation(query.name, query.args));
        let answers = values.answers.into_iter().chain(values.observations);
        let found: Option<BTreeMap<_, _>> = declared
            .chain(observed)
            .zip(answers)
            .map(|(request, answer)| Some((request, answer.terminal?)))
            .collect();

        let scope = top(&mut self.stack);
        let Some(found) = found else {
            return Ok(scope.suspend());
        };
        for number in &group.handles {
            if let Some(handle) = scope.handles.get_mut(number)
                && handle.answer.is_none()
            {
                handle.answer = found.get(&handle.request).cloned();
            }
        }
        Ok(scope.outcome(&group.handles))
    }

    /// Run the next policy that the group needs, or send its question.
    fn ask_group(&mut self, app: &Application, mut group: Group) -> Result<Transfer, Error> {
        while let Some((name, args)) = group.observations.pop_front() {
            let has_policy = app
                .observable(&name)
                .is_some_and(|observable| observable.rules.is_some());
            let query = Query {
                name,
                args,
                rules: None,
            };
            if has_policy {
                let (name, args) = (query.name.clone(), query.args.clone());
                return Ok(self.run_policy(name, args, Then::Ask(group, query)));
            }
            group.queries.push(query);
        }
        let fetch = Fetch {
            r#fn: top(&mut self.stack).asked.function.name.clone(),
            effects: group.declarations.clone(),
            observations: group.queries.clone(),
            ..Default::default()
        };
        self.ask(Site::Fetch(fetch), Question::Group(group))
    }

    pub(super) fn run_policy(&mut self, name: String, payload: String, then: Then) -> Transfer {
        self.last_token += 1;
        let token = self.last_token;
        let run = RunPolicy {
            token,
            name,
            payload,
            observation: matches!(then, Then::Ask(..)),
            decision: matches!(then, Then::Decide(_)),
        };
        self.policy = Some(Policy { token, then });
        Transfer::Policy(run)
    }

    fn stage(&mut self, declaration: Declaration) -> Result<Transfer, Error> {
        let ordinal = self.batches.emit(Site::Declare(declaration))?;
        self.handle(Request::Declaration(ordinal))
    }

    fn handle(&mut self, request: Request) -> Result<Transfer, Error> {
        if self.last_handle >= MAX_HANDLES {
            return Err(Error::Closed(
                closed::Code::LimitExceeded,
                "the job has too many handles",
            ));
        }
        self.last_handle += 1;
        let scope = top(&mut self.stack);
        let handle = Handle {
            request,
            answer: None,
        };
        scope.handles.insert(self.last_handle, handle);
        Ok(Transfer::Resume(Resume {
            token: scope.token,
            handle: Some(self.last_handle),
            ..Default::default()
        }))
    }
}

/// Decoding drops unknown fields, which could change what a rule means, so they are invalid.
fn normalized(app: &Application, raw: &[u8]) -> Option<Rules> {
    let mut rules = Rules::decode(raw).ok()?;
    if rules.encode_to_vec() != raw {
        return None;
    }
    rules::normalize(&app.declarations, &mut rules).ok()?;
    Some(rules)
}
