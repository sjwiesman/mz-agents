//! Choose the handler that a provider job needs, and decide what its end says about the outcome.
//!
//! A write whose result is lost may have happened, so the outcome is unknown unless the handler says
//! otherwise. Only a refusal or a retryable error means that nothing happened.

use alloc::{format, string::String};

use crate::application::{Application, MAX_NUMBER};
use crate::proto::mz_workflows::host::{
    ProviderResult, RunProvider, closed, provider_result::Event, run_provider::Kind,
};
use crate::proto::mz_workflows_contracts::protocol::{
    Act, Observe, Outcome, frame::Message, outcome::Status,
};
use crate::proto::mz_workflows_contracts::{Provider, Schema, action};
use crate::{Error, inactive, invalid, protocol_error, values};

/// The handler in control of a job.
pub struct Handler {
    token: i64,
    kind: Kind,
    timeout_ms: i64,
    /// The type of what it returns. A handler that reverses something has none and returns null.
    returns: Option<Schema>,
}

impl Handler {
    pub fn start(
        app: &Application,
        token: i64,
        message: Message,
    ) -> Result<(Self, RunProvider), Error> {
        let (mut run, returns) = match message {
            Message::Act(act) => change(app, act, false)?,
            Message::Inquire(act) => change(app, act, true)?,
            Message::Observe(observe) => question(app, observe)?,
            _ => return Err(protocol_error("the frame is not for a provider")),
        };
        run.token = token;
        let handler = Self {
            token,
            kind: run.kind(),
            timeout_ms: run.timeout_ms,
            returns,
        };
        Ok((handler, run))
    }

    pub fn outcome(&self, result: ProviderResult) -> Result<Outcome, Error> {
        if result.token != self.token {
            return Err(inactive());
        }
        let event = result
            .event
            .ok_or_else(|| invalid("the result has no event"))?;
        let status = match event {
            Event::Returned(value) => {
                let value = Some(value).filter(|value| self.accepts(value));
                return self.returned(value, result.usage);
            }
            Event::Invalid(_) => return self.returned(None, result.usage),
            Event::Refusal(reason) => Status::Refusal(reason),
            // A lookup that could not run is asked again.
            Event::Retryable(reason) if self.kind == Kind::Lookup => Status::Unknown(reason),
            Event::Retryable(reason) => Status::Retryable(reason),
            Event::Unknown(reason) if reason.is_empty() => {
                Status::Unknown("the outcome is unknown".into())
            }
            Event::Unknown(reason) => Status::Unknown(reason),
            Event::TimedOut(_) => {
                let seconds = seconds(self.timeout_ms);
                Status::Unknown(format!("no answer within {seconds} seconds"))
            }
            Event::Failed(_) => Status::Unknown("the provider failed".into()),
        };
        Ok(Outcome {
            status: Some(status),
            usage: None,
        })
    }

    /// The handler ran to its end. Without a value, what it returned does not have the declared type.
    fn returned(&self, value: Option<String>, usage: Option<i64>) -> Result<Outcome, Error> {
        // The usage was settled with the call, so a lookup has none.
        let usage = usage.filter(|_| self.kind != Kind::Lookup);
        let measured = usage.is_none_or(|usage| (0..=MAX_NUMBER).contains(&usage));
        let (status, usage) = match value {
            Some(value) if measured => (Status::Result(value), usage),
            _ if self.kind == Kind::Observe => {
                let reason = if measured {
                    "the observation was invalid"
                } else {
                    "expected a usage from 0 to 10**15"
                };
                return Err(Error::Closed(closed::Code::HostFailed, reason));
            }
            // The write happened. Without a usage the whole estimate stays spent.
            _ if !measured => (Status::Unknown("the usage was invalid".into()), None),
            _ => (Status::Unknown("the receipt was invalid".into()), usage),
        };
        Ok(Outcome {
            status: Some(status),
            usage,
        })
    }

    fn accepts(&self, value: &str) -> bool {
        match &self.returns {
            Some(schema) => values::decode(schema, value).is_ok(),
            None => value == "null",
        }
    }
}

fn question(app: &Application, observe: Observe) -> Result<(RunProvider, Option<Schema>), Error> {
    let query = observe
        .query
        .ok_or_else(|| protocol_error("the request has no question"))?;
    let observable = app
        .observable(&query.name)
        .ok_or_else(|| protocol_error("the observable is unknown"))?;
    check(observable.args.as_ref(), &query.args)?;
    let run = RunProvider {
        kind: Kind::Observe.into(),
        name: query.name,
        timeout_ms: observable.timeout_ms,
        args: query.args,
        ..Default::default()
    };
    Ok((run, observable.result.clone()))
}

fn change(
    app: &Application,
    act: Act,
    lookup: bool,
) -> Result<(RunProvider, Option<Schema>), Error> {
    let provider =
        provider(app, &act.action).ok_or_else(|| protocol_error("the action has no provider"))?;
    let (kind, known) = if lookup {
        (Kind::Lookup, provider.lookup_ms > 0)
    } else if act.target.is_none() {
        (Kind::Undo, provider.undo)
    } else if act.previous.is_some() {
        (Kind::Update, provider.update)
    } else {
        (Kind::Apply, true)
    };
    if !known {
        return Err(protocol_error("the action has no such handler"));
    }
    let mut receipt = None;
    if matches!(kind, Kind::Update | Kind::Undo) {
        let known = act
            .receipt
            .ok_or_else(|| protocol_error("the handler needs a receipt"))?;
        check(provider.receipt.as_ref(), &known)?;
        receipt = Some(known);
    }
    if kind != Kind::Undo {
        let target = act
            .target
            .as_ref()
            .ok_or_else(|| protocol_error("the handler needs a target"))?;
        let key = app
            .action(&act.action)
            .and_then(|action| action.identity.as_ref().zip(action.target.as_ref()))
            .and_then(|(by, schema)| values::identify(by, schema, target).ok());
        if key.as_ref() != Some(&act.key) {
            return Err(protocol_error(
                "the target does not match its action and key",
            ));
        }
    }
    let run = RunProvider {
        kind: kind.into(),
        name: act.action,
        timeout_ms: provider.timeout_ms,
        receipt,
        target: act.target,
        operation: act.operation,
        owner: act.owner,
        key: act.key,
        ..Default::default()
    };
    let returns = provider.receipt.filter(|_| kind != Kind::Undo);
    Ok((run, returns))
}

/// The settings of an action's provider. An inverse can only be applied, within the timeout of what it
/// reverses.
fn provider(app: &Application, name: &str) -> Option<Provider> {
    match app.action(name)?.kind.as_ref()? {
        action::Kind::Provider(provider) => Some(provider.clone()),
        action::Kind::Inverse(inverse) => match app.action(&inverse.action)?.kind.as_ref()? {
            action::Kind::Provider(provider) => Some(Provider {
                timeout_ms: provider.timeout_ms,
                ..Default::default()
            }),
            _ => None,
        },
        action::Kind::Allocation(_) => None,
    }
}

fn check(schema: Option<&Schema>, text: &str) -> Result<(), Error> {
    match schema.map(|schema| values::decode(schema, text)) {
        Some(Ok(_)) => Ok(()),
        _ => Err(protocol_error("a value of the request has the wrong type")),
    }
}

/// `20` is `0.02`, and `10000` is `10`.
fn seconds(ms: i64) -> String {
    let text = format!("{}.{:03}", ms / 1000, ms % 1000);
    text.trim_end_matches('0').trim_end_matches('.').into()
}

#[cfg(test)]
mod tests {
    #[test]
    fn timeout_messages_use_seconds_without_rounding() {
        for (ms, expected) in [(10_000, "10"), (20, "0.02"), (1_234_567_891, "1234567.891")] {
            assert_eq!(super::seconds(ms), expected);
        }
    }
}
