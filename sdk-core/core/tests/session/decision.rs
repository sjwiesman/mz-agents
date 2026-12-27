//! Time, sleep and decisions with their policies and reviews.

use std::collections::BTreeMap;

use super::contracts::{function::Kind, r#type::Kind as Shape};
use super::effects::{
    ORDER, answer_policy, commit, fail, of, record, schema, shipping, take, text,
};
use super::proto::mz_workflows::host::{Clock, Decide, Pause, Review, RunPolicy, Sleep};
use super::proto::mz_workflows_contracts::protocol::{Final, Until};
use super::rejected::Code::{InactiveToken, InvalidInput, NotGranted, Stopped, UnexpectedInput};
use super::*;

/// The epoch of every assignment in these tests.
const READ_AT: i64 = 10;
/// A row as Materialize could write it, with a space and an unsorted key.
const ROW: &str = r#"{"id": "o1","boxes":2}"#;
const PAGE: &str = r#"{"rows": [{"id":"a"},{"id":"b"}], "id": "p"}"#;

/// The shipping application with three decisions: `plain`, `ruled` and `screen`, which has a page.
fn deciding() -> contracts::Application {
    let list = |item| {
        of(Shape::List(Box::new(contracts::List {
            item: Some(Box::new(item)),
            ..Default::default()
        })))
    };
    let view = |name: &str, row| contracts::View {
        name: name.into(),
        key_column: "id".into(),
        row: schema(row),
        ..Default::default()
    };
    let decision = |name: &str, over: &str, page, rules, result| contracts::Function {
        name: name.into(),
        kind: Some(Kind::Decision(contracts::Decision {
            over: over.into(),
            page,
            rules,
        })),
        result: schema(result),
        views: vec!["app.orders".into(), "app.votes".into()],
        ..Default::default()
    };
    let page = contracts::Page {
        items: "rows".into(),
        key: "id".into(),
        limit: 10,
    };
    let mut app = shipping();
    let rows = list(record(&[("id", text())]));
    app.views
        .push(view("app.pages", record(&[("id", text()), ("rows", rows)])));
    app.views.push(view(
        "app.votes",
        record(&[("id", text()), ("outcome", text())]),
    ));
    let rules = Some(Default::default());
    app.functions.extend([
        decision("plain", "app.orders", None, None, text()),
        decision("ruled", "app.orders", None, rules, text()),
        decision("screen", "app.pages", Some(page), None, list(text())),
    ]);
    app.functions.sort_by(|a, b| a.name.cmp(&b.name));
    app
}

/// A session in which this function has token 1 and control.
fn start(function: &str, row: &str) -> Host {
    let mut host = Host::serve(&deciding());
    host.expect(
        receive(&invoke(function, row)),
        vec![],
        run(1, function, row),
    );
    host
}

fn clock(token: i64) -> Operation {
    Operation::Clock(Clock { token })
}

fn sleep(token: i64, deadline_ms: i64) -> Operation {
    Operation::Sleep(Sleep { token, deadline_ms })
}

fn time(token: i64) -> Transfer {
    Transfer::Resume(Resume {
        token,
        read_at_ms: Some(READ_AT),
        ..Default::default()
    })
}

fn proposal(result: &str) -> Decide {
    Decide {
        token: 1,
        result: result.into(),
        ..Default::default()
    }
}

fn review() -> Review {
    Review {
        source: "app.votes".into(),
        accept: "yes".into(),
        release: BTreeMap::from([("expired".into(), "\"late\"".into())]),
        timeout_ms: Some(1_000),
    }
}

fn last(first: u64, outcome: Outcome) -> Vec<Frame> {
    vec![batch(first, vec![end(outcome)]), finish(first)]
}

#[test]
fn time_is_the_epoch_of_the_assignment() {
    let mut host = start("ship", ORDER);
    for _ in 0..2 {
        host.expect(clock(1), vec![], time(1));
    }
    // A time that has come does not interrupt the call, and none of this is a fact.
    for due in [i64::MIN, 0, READ_AT] {
        host.expect(sleep(1, due), vec![], resume(1, None));
    }
    host.rejects(clock(2), 2, InactiveToken);
    host.rejects(sleep(2, 99), 2, InactiveToken);
    host.idle(complete(1, "\"\""), last(1, Outcome::Result("\"\"".into())));
}

#[test]
fn a_sleep_ends_the_job_at_its_deadline() {
    let mut host = start("ship", ORDER);
    host.step(commit(1, "send", ORDER));
    host.expect(sleep(1, READ_AT + 1), vec![], unwind(1));
    for operation in [clock(1), sleep(1, 0), complete(1, "\"\"")] {
        host.rejects(operation, 1, Stopped);
    }
    // What the call asked for before it sleeps still goes out.
    let (frames, transfer) = host.step(unwound(1));
    assert!(matches!(transfer, Transfer::Idle(_)));
    let Some(Message::Batch(sent)) = &frames[0].message else {
        panic!("expected a batch");
    };
    assert!(matches!(sent.facts[0].site, Some(Site::Declare(_))));
    let deadline = end(Outcome::DeadlineMs(READ_AT + 1));
    assert_eq!(sent.facts[1].site, Some(deadline));
    assert_eq!(frames[1..], [finish(2)]);
}

#[test]
fn a_sleeping_child_suspends_its_caller() {
    let mut host = start("ship", ORDER);
    host.ask(call(1, "quote", r#"["a"]"#));
    host.step(receive(&found(0, None)));
    host.expect(clock(2), vec![], time(2));
    host.expect(sleep(2, 50), vec![], unwind(2));
    host.expect(unwound(2), vec![], unwind(1));
    let ends = vec![end(Outcome::DeadlineMs(50)), end(Outcome::Suspended(true))];
    host.idle(unwound(1), vec![batch(2, ends), finish(3)]);
}

#[test]
fn a_decision_reads_and_decides() {
    let mut host = start("plain", ROW);
    host.rejects(clock(1), 1, NotGranted);
    // Even a time in the past would make the result depend on the clock.
    host.rejects(sleep(1, 0), 1, NotGranted);
    host.rejects(complete(1, "\"paid\""), 1, UnexpectedInput);
    host.rejects(call(1, "quote", r#"["a"]"#), 1, NotGranted);
    host.rejects(commit(1, "send", ORDER), 1, NotGranted);
    host.rejects(Operation::Pause(Pause { token: 1 }), 1, UnexpectedInput);
    host.ask(read(1, "app.votes", "o1"));
    host.rejects(Operation::Decide(proposal("\"paid\"")), 1, UnexpectedInput);
    host.expect(receive(&values(1, None)), vec![], resume(1, None));
    let made = Final {
        result: "\"paid\"".into(),
        ..Default::default()
    };
    host.idle(
        Operation::Decide(proposal("\"paid\"")),
        last(2, Outcome::Final(made)),
    );

    let mut host = start("ship", ORDER);
    host.rejects(Operation::Decide(proposal("\"paid\"")), 1, UnexpectedInput);
}

#[test]
fn a_blocked_decision_unwinds() {
    let mut host = start("plain", ROW);
    host.ask(read(1, "app.votes", "o1"));
    host.expect(receive(&blocked()), vec![], unwind(1));
    host.rejects(Operation::Decide(proposal("\"paid\"")), 1, Stopped);
    host.idle(unwound(1), last(2, Outcome::Suspended(true)));
}

#[test]
fn the_policy_of_a_decision_ends_the_job() {
    for (deadline, sent) in [(None, None), (Some(-5), Some(1)), (Some(99), Some(99))] {
        let mut host = start("ruled", ROW);
        let decide = Decide {
            otherwise: Some("\"late\"".into()),
            deadline_ms: deadline,
            pending: Some(review()),
            ..proposal("\"paid\"")
        };
        // The policy gets the row as it came, under a token of its own.
        let policy = Transfer::Policy(RunPolicy {
            token: 2,
            name: "ruled".into(),
            payload: ROW.into(),
            observation: false,
            decision: true,
        });
        host.expect(Operation::Decide(decide.clone()), vec![], policy);
        host.rejects(Operation::Decide(decide), 1, InactiveToken);
        host.rejects(unwound(1), 1, InactiveToken);
        host.rejects(complete(2, "\"paid\""), 2, UnexpectedInput);
        host.rejects(answer_policy(2, &take(&[1_001])), 2, InvalidInput);

        let review = review();
        let made = Final {
            result: "\"paid\"".into(),
            otherwise: Some("\"late\"".into()),
            pending: Some(Until {
                source: review.source,
                accept: review.accept,
                release: review.release,
                timeout_ms: review.timeout_ms,
            }),
            deadline_ms: sent,
            rules: Some(take(&[2])),
        };
        host.idle(
            answer_policy(2, &take(&[1, 1])),
            last(1, Outcome::Final(made)),
        );
        // The next job goes on after the token of the policy.
        host.expect(receive(&invoke("ruled", ROW)), vec![], run(3, "ruled", ROW));
    }

    // Rules are present even if the policy yields none.
    let mut host = start("ruled", ROW);
    host.step(Operation::Decide(Decide {
        otherwise: Some("\"late\"".into()),
        ..proposal("\"paid\"")
    }));
    let made = Final {
        result: "\"paid\"".into(),
        otherwise: Some("\"late\"".into()),
        rules: Some(Default::default()),
        ..Default::default()
    };
    host.idle(
        answer_policy(2, &Default::default()),
        last(1, Outcome::Final(made)),
    );

    // The callback has returned, so it cannot unwind if the policy raises an error.
    let mut host = start("ruled", ROW);
    host.step(Operation::Decide(Decide {
        otherwise: Some("\"late\"".into()),
        ..proposal("\"paid\"")
    }));
    host.idle(fail(2, "rules"), last(1, Outcome::Failure("rules".into())));
}

#[test]
fn an_invalid_proposal_leaves_the_decision_in_control() {
    let mut host = start("plain", ROW);
    let with = |change: fn(&mut Decide)| {
        let mut decide = proposal("\"paid\"");
        change(&mut decide);
        decide
    };
    for decide in [
        proposal("1"),
        proposal("paid"),
        proposal(" \"paid\""),
        with(|decide| decide.otherwise = Some("\"late\"".into())),
        with(|decide| decide.deadline_ms = Some(99)),
    ] {
        host.rejects(Operation::Decide(decide), 1, InvalidInput);
    }
    let reviews: [fn(&mut Review); 11] = [
        // A view without an outcome, one that is not in uses, and none.
        |review| review.source = "app.orders".into(),
        |review| review.source = "app.pages".into(),
        |review| review.source.clear(),
        |review| review.accept = " \u{1f}".into(),
        |review| review.accept = "expired".into(),
        |review| {
            review.release.insert(" ".into(), "\"no\"".into());
        },
        |review| {
            review.release.insert("no".into(), "1".into());
        },
        |review| review.release.clear(),
        |review| review.timeout_ms = Some(0),
        |review| review.timeout_ms = Some(-1),
        |review| review.timeout_ms = Some(10_i64.pow(15) + 1),
    ];
    for change in reviews {
        let mut pending = review();
        change(&mut pending);
        let decide = Decide {
            pending: Some(pending),
            ..proposal("\"paid\"")
        };
        host.rejects(Operation::Decide(decide), 1, InvalidInput);
    }
    // A review needs no rules, and one without a timeout needs no label for it.
    let patient = Review {
        release: BTreeMap::new(),
        timeout_ms: None,
        ..review()
    };
    let (frames, transfer) = host.step(Operation::Decide(Decide {
        pending: Some(patient),
        ..proposal("\"paid\"")
    }));
    assert_eq!((frames.len(), frames[1].clone()), (2, finish(1)));
    assert!(matches!(transfer, Transfer::Idle(_)));

    let mut host = start("ruled", ROW);
    host.rejects(Operation::Decide(proposal("\"paid\"")), 1, InvalidInput);
    let mistyped = Decide {
        otherwise: Some("1".into()),
        ..proposal("\"paid\"")
    };
    host.rejects(Operation::Decide(mistyped), 1, InvalidInput);
}

#[test]
fn a_page_has_one_result_for_each_item() {
    let mut host = start("screen", PAGE);
    for result in ["\"x\"", "[]", r#"["x"]"#, r#"["x","y","z"]"#, r#"["x",1]"#] {
        host.rejects(Operation::Decide(proposal(result)), 1, InvalidInput);
    }
    let reviewed = Decide {
        pending: Some(Review {
            release: BTreeMap::new(),
            timeout_ms: None,
            ..review()
        }),
        ..proposal(r#"["x","y"]"#)
    };
    host.rejects(Operation::Decide(reviewed), 1, InvalidInput);
    let made = Final {
        result: r#"["x","y"]"#.into(),
        ..Default::default()
    };
    host.idle(
        Operation::Decide(proposal(r#"["x","y"]"#)),
        last(1, Outcome::Final(made)),
    );

    let mut host = start("screen", "{}");
    host.closes(
        Operation::Decide(proposal("[]")),
        closed::Code::ProtocolError,
        true,
    );
}

#[test]
fn damaged_decisions_never_reach_a_defect() {
    let decide = Decide {
        otherwise: Some("\"late\"".into()),
        deadline_ms: Some(99),
        pending: Some(review()),
        ..proposal("\"paid\"")
    };
    let script = vec![
        receive(&invoke("ruled", ROW)),
        Operation::Decide(decide),
        answer_policy(2, &take(&[1])),
        receive(&invoke("ship", ORDER)),
        clock(3),
        sleep(3, 99),
        unwound(3),
    ];
    survives_damage(&deciding(), script);
}
