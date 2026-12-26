//! Jobs for a provider: which handler runs, and what the runtime hears about its end.

use super::effects::{ORDER, shipping};
use super::proto::mz_workflows::host::{
    ProviderResult, RunProvider, provider_result::Event, run_provider::Kind,
};
use super::proto::mz_workflows_contracts::protocol::{Observe, Query, outcome::Status};
use super::*;

fn act() -> Act {
    Act {
        owner: "ship:o1".into(),
        action: "book".into(),
        key: "o1".into(),
        target: Some(ORDER.into()),
        operation: "op".into(),
        ..Default::default()
    }
}

/// The change of a booking that has the receipt `"t"`.
fn update() -> Act {
    Act {
        previous: Some(r#"{"boxes":1,"id":"o1"}"#.into()),
        receipt: Some("\"t\"".into()),
        ..act()
    }
}

fn undo() -> Act {
    Act {
        target: None,
        ..update()
    }
}

fn inverse() -> Act {
    Act {
        action: "book$compensate".into(),
        key: "op".into(),
        target: Some(r#"{"operation":"op","receipt":"\"t\"","target":"{}"}"#.into()),
        ..act()
    }
}

fn question(name: &str, args: &str) -> Message {
    let query = Some(Query {
        name: name.into(),
        args: args.into(),
        rules: None,
    });
    Message::Observe(Observe { query })
}

fn rate() -> Message {
    question("rate", r#"["EUR"]"#)
}

fn provided(token: i64, usage: Option<i64>, event: Event) -> Operation {
    let event = Some(event);
    Operation::ProviderResult(ProviderResult {
        token,
        usage,
        event,
    })
}

fn start(message: Message) -> (Host, RunProvider) {
    let mut host = Host::serve(&shipping());
    let (frames, transfer) = host.step(receive(&pinned(message)));
    assert!(frames.is_empty());
    let Transfer::Provider(run) = transfer else {
        panic!("expected a provider, got {transfer:?}");
    };
    assert_eq!(run.token, 1);
    (host, run)
}

fn outcome(status: Status, usage: Option<i64>) -> Frame {
    pinned(Message::Outcome(contracts::protocol::Outcome {
        usage,
        status: Some(status),
    }))
}

#[test]
fn each_request_has_a_handler() {
    let booking = RunProvider {
        token: 1,
        name: "book".into(),
        timeout_ms: 5_000,
        operation: "op".into(),
        owner: "ship:o1".into(),
        key: "o1".into(),
        target: Some(ORDER.into()),
        ..Default::default()
    };
    let with = |kind: Kind, run: &RunProvider| RunProvider {
        kind: kind.into(),
        ..run.clone()
    };
    let changed = RunProvider {
        receipt: Some("\"t\"".into()),
        ..booking.clone()
    };
    let undone = RunProvider {
        target: None,
        ..changed.clone()
    };
    let reversed = RunProvider {
        name: "book$compensate".into(),
        key: "op".into(),
        target: inverse().target,
        ..booking.clone()
    };
    let observed = RunProvider {
        token: 1,
        name: "rate".into(),
        timeout_ms: 50,
        args: r#"["EUR"]"#.into(),
        ..Default::default()
    };
    for (message, expected) in [
        (Message::Act(act()), with(Kind::Apply, &booking)),
        (Message::Act(update()), with(Kind::Update, &changed)),
        (Message::Act(undo()), with(Kind::Undo, &undone)),
        (Message::Act(inverse()), with(Kind::Apply, &reversed)),
        // A lookup needs no receipt, even for an update.
        (Message::Inquire(update()), with(Kind::Lookup, &booking)),
        (rate(), with(Kind::Observe, &observed)),
    ] {
        assert_eq!(start(message).1, expected);
    }
}

#[test]
fn a_request_without_a_handler_ends_the_session() {
    let send = |act: Act| Act {
        action: "send".into(),
        ..act
    };
    let action = |name: &str| Act {
        action: name.into(),
        ..act()
    };
    let without_receipt = |act: Act| Act {
        receipt: None,
        ..act
    };
    let target = |target: &str| Act {
        target: Some(target.into()),
        ..act()
    };
    for message in [
        Message::Act(send(update())),
        Message::Act(send(undo())),
        Message::Inquire(send(act())),
        Message::Inquire(undo()),
        Message::Inquire(inverse()),
        Message::Act(Act {
            target: None,
            receipt: Some("null".into()),
            ..inverse()
        }),
        Message::Act(without_receipt(update())),
        Message::Act(without_receipt(undo())),
        Message::Act(Act {
            receipt: Some("1".into()),
            ..undo()
        }),
        Message::Act(action("room")),
        Message::Act(action("other")),
        Message::Act(target("{}")),
        // This is another order than the key says.
        Message::Act(target(r#"{"boxes":2,"id":"o2"}"#)),
        question("other", "[]"),
        question("rate", "[1]"),
        Message::Observe(Observe { query: None }),
    ] {
        let mut host = Host::serve(&shipping());
        host.closes(receive(&pinned(message)), closed::Code::ProtocolError, true);
    }
}

#[test]
fn an_outcome_says_only_what_is_certain() {
    let unknown = |reason: &str| Status::Unknown(reason.into());
    let receipt = || Event::Returned("\"t\"".into());
    let done = || Status::Result("\"t\"".into());
    let null = || Event::Returned("null".into());
    let apply = || Message::Act(act());
    let look = || Message::Inquire(act());
    let most = 10_i64.pow(15);
    for (message, usage, event, status, reported) in [
        (apply(), None, receipt(), done(), None),
        (apply(), Some(7), receipt(), done(), Some(7)),
        (
            Message::Act(undo()),
            Some(-1),
            null(),
            unknown("the usage was invalid"),
            None,
        ),
        (
            Message::Act(update()),
            Some(0),
            Event::Invalid(true),
            unknown("the receipt was invalid"),
            Some(0),
        ),
        // An explicit zero gives the estimate back, and no usage keeps it.
        (apply(), Some(0), receipt(), done(), Some(0)),
        (apply(), Some(most), receipt(), done(), Some(most)),
        (
            apply(),
            Some(most + 1),
            receipt(),
            unknown("the usage was invalid"),
            None,
        ),
        (
            apply(),
            Some(-1),
            Event::Invalid(true),
            unknown("the usage was invalid"),
            None,
        ),
        (
            apply(),
            Some(3),
            Event::Invalid(true),
            unknown("the receipt was invalid"),
            Some(3),
        ),
        (
            apply(),
            None,
            Event::Returned("7".into()),
            unknown("the receipt was invalid"),
            None,
        ),
        (
            Message::Act(undo()),
            None,
            null(),
            Status::Result("null".into()),
            None,
        ),
        (
            Message::Act(undo()),
            None,
            receipt(),
            unknown("the receipt was invalid"),
            None,
        ),
        (
            Message::Act(inverse()),
            None,
            null(),
            Status::Result("null".into()),
            None,
        ),
        (
            apply(),
            None,
            Event::Refusal("full".into()),
            Status::Refusal("full".into()),
            None,
        ),
        (
            apply(),
            None,
            Event::Retryable("busy".into()),
            Status::Retryable("busy".into()),
            None,
        ),
        (
            apply(),
            None,
            Event::Unknown("lost".into()),
            unknown("lost"),
            None,
        ),
        (
            apply(),
            None,
            Event::Unknown("".into()),
            unknown("the outcome is unknown"),
            None,
        ),
        (
            apply(),
            None,
            Event::TimedOut(true),
            unknown("no answer within 5 seconds"),
            None,
        ),
        (
            apply(),
            None,
            Event::Failed(true),
            unknown("the provider failed"),
            None,
        ),
        (look(), Some(-1), receipt(), done(), None),
        (
            look(),
            None,
            Event::Refusal(String::new()),
            Status::Refusal(String::new()),
            None,
        ),
        (
            look(),
            Some(3),
            Event::Invalid(true),
            unknown("the receipt was invalid"),
            None,
        ),
        (
            look(),
            None,
            Event::Retryable("busy".into()),
            unknown("busy"),
            None,
        ),
        (
            rate(),
            Some(7),
            Event::Returned("4".into()),
            Status::Result("4".into()),
            Some(7),
        ),
        (
            rate(),
            None,
            Event::Refusal("no".into()),
            Status::Refusal("no".into()),
            None,
        ),
        (
            rate(),
            None,
            Event::TimedOut(true),
            unknown("no answer within 0.05 seconds"),
            None,
        ),
    ] {
        let (mut host, _) = start(message);
        // One frame, without a finish.
        host.idle(provided(1, usage, event), vec![outcome(status, reported)]);
    }
}

#[test]
fn an_invalid_observation_ends_the_session() {
    for (usage, event) in [
        (None, Event::Invalid(true)),
        (None, Event::Returned("\"four\"".into())),
        (Some(-1), Event::Returned("4".into())),
        (Some(10_i64.pow(15) + 1), Event::Returned("4".into())),
        (Some(-1), Event::Invalid(true)),
    ] {
        let (mut host, _) = start(rate());
        host.closes(provided(1, usage, event), closed::Code::HostFailed, true);
    }
}

#[test]
fn a_handler_ends_once() {
    use rejected::Code::{InactiveToken, InvalidInput, UnexpectedInput};
    let done = |token| provided(token, None, Event::Returned("\"t\"".into()));
    let (mut host, _) = start(Message::Act(act()));
    host.rejects(done(2), 2, InactiveToken);
    host.rejects(complete(1, "\"t\""), 1, UnexpectedInput);
    host.rejects(receive(&pinned(Message::Act(act()))), 0, UnexpectedInput);
    let nothing = ProviderResult {
        token: 1,
        ..Default::default()
    };
    host.rejects(Operation::ProviderResult(nothing), 1, InvalidInput);
    let applied = || vec![outcome(Status::Result("\"t\"".into()), None)];
    host.idle(done(1), applied());
    host.rejects(done(1), 1, UnexpectedInput);

    // Tokens go on from here, whatever the next job is.
    host.expect(
        receive(&invoke("ship", ORDER)),
        vec![],
        run(2, "ship", ORDER),
    );
    host.rejects(done(2), 2, UnexpectedInput);
    host.step(complete(2, "\"\""));
    let (_, transfer) = host.step(receive(&pinned(Message::Act(act()))));
    assert!(matches!(transfer, Transfer::Provider(run) if run.token == 3));
    host.rejects(done(1), 1, InactiveToken);
    host.idle(done(3), applied());
}

#[test]
fn a_cancelled_handler_reports_nothing() {
    for (reason, code, reported) in [
        (Reason::Cancelled, closed::Code::Cancelled, false),
        (Reason::HostFailed, closed::Code::HostFailed, true),
    ] {
        let (mut host, _) = start(Message::Act(act()));
        host.closes(abort(reason.into()), code, reported);
        let late = provided(1, None, Event::Returned("\"t\"".into()));
        host.closes(late, code, false);
    }
}
