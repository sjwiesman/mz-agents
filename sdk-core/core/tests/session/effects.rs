//! Actions, observations, their policies and the waits for them, in a shipping application.

use super::contracts::{action, function, pool, rule, r#type::Kind as Shape};
use super::proto::mz_workflows::host::{
    Declare, Fail, ObserveRequest, Pause, PolicyResult, RunPolicy, Wait,
};
use super::proto::mz_workflows_contracts::protocol::{
    Answer, Declaration, Query, answer::Terminal,
};
use super::*;

pub const ORDER: &str = r#"{"boxes":2,"id":"o1"}"#;

pub fn of(kind: Shape) -> contracts::Type {
    contracts::Type { kind: Some(kind) }
}

pub fn text() -> contracts::Type {
    of(Shape::Text(Default::default()))
}

fn integer() -> contracts::Type {
    of(Shape::Integer(Default::default()))
}

pub fn record(fields: &[(&str, contracts::Type)]) -> contracts::Type {
    let fields = fields.iter().map(|(name, of)| contracts::Field {
        name: (*name).into(),
        r#type: Some(of.clone()),
    });
    of(Shape::Record(contracts::Record {
        fields: fields.collect(),
    }))
}

pub fn schema(root: contracts::Type) -> Option<contracts::Schema> {
    Some(contracts::Schema {
        root: Some(root),
        definitions: vec![],
    })
}

fn args() -> Option<contracts::Schema> {
    schema(of(Shape::Tuple(contracts::Tuple {
        items: vec![text()],
    })))
}

/// `ship` can ask for everything. `book` and `rate` have policies, and `send` and `stock` have none.
pub fn shipping() -> contracts::Application {
    let names = |names: &[&str]| {
        names
            .iter()
            .map(|&name| name.to_owned())
            .collect::<Vec<_>>()
    };
    let order = || record(&[("boxes", integer()), ("id", text())]);
    let action = |name: &str, target, key: &str, kind| contracts::Action {
        name: name.into(),
        target: schema(target),
        identity: Some(contracts::Identity {
            fields: vec![key.into()],
        }),
        kind: Some(kind),
    };
    let observable = |name: &str, rules| contracts::Observable {
        name: name.into(),
        version: "1".into(),
        args: args(),
        result: schema(integer()),
        timeout_ms: 50,
        ttl_ms: 0,
        rules,
    };
    let compute = |name: &str, commit: &[&str]| contracts::Function {
        name: name.into(),
        kind: Some(function::Kind::Compute(contracts::Compute { args: args() })),
        result: schema(integer()),
        commit: names(commit),
        ..Default::default()
    };
    let provider = contracts::Provider {
        receipt: schema(text()),
        timeout_ms: 5_000,
        ..Default::default()
    };
    contracts::Application {
        version: 1,
        build: "test".into(),
        views: vec![contracts::View {
            name: "app.orders".into(),
            key_column: "id".into(),
            row: schema(order()),
            ..Default::default()
        }],
        functions: vec![
            compute("acts", &["send"]),
            compute("quote", &[]),
            contracts::Function {
                name: "ship".into(),
                kind: Some(function::Kind::Workflow(contracts::Workflow {
                    over: "app.orders".into(),
                })),
                result: schema(text()),
                calls: names(&["acts", "quote"]),
                observes: names(&["rate", "stock"]),
                maintain: names(&["book", "room"]),
                commit: names(&["book", "book$compensate", "send"]),
                ..Default::default()
            },
        ],
        actions: vec![
            action(
                "book",
                order(),
                "id",
                action::Kind::Provider(contracts::Provider {
                    update: true,
                    undo: true,
                    lookup_ms: 30_000,
                    rules: Some(Default::default()),
                    ..provider.clone()
                }),
            ),
            action(
                "book$compensate",
                record(&[
                    ("operation", text()),
                    ("receipt", text()),
                    ("target", text()),
                ]),
                "operation",
                action::Kind::Inverse(contracts::Inverse {
                    action: "book".into(),
                }),
            ),
            action(
                "room",
                order(),
                "id",
                action::Kind::Allocation(contracts::Allocation {
                    rules: Some(Default::default()),
                    ..Default::default()
                }),
            ),
            action("send", order(), "id", action::Kind::Provider(provider)),
        ],
        observables: vec![
            observable("rate", Some(Default::default())),
            observable("stock", None),
        ],
        pools: vec![contracts::Pool {
            name: "trucks".into(),
            supply: Some(pool::Supply::Fixed(5)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A session in which `ship` has token 1 and control.
fn start() -> Host {
    let mut host = Host::serve(&shipping());
    host.expect(
        receive(&invoke("ship", ORDER)),
        vec![],
        run(1, "ship", ORDER),
    );
    host
}

pub fn commit(token: i64, action: &str, target: &str) -> Operation {
    Operation::Declare(Declare {
        token,
        action: action.into(),
        target: target.into(),
        ..Default::default()
    })
}

fn maintain(token: i64, action: &str, promote_after_ms: Option<i64>) -> Operation {
    Operation::Declare(Declare {
        token,
        action: action.into(),
        target: ORDER.into(),
        maintain: true,
        promote_after_ms,
    })
}

fn observe(token: i64, name: &str, args: &str) -> Operation {
    Operation::Observe(ObserveRequest {
        token,
        name: name.into(),
        args: args.into(),
    })
}

fn wait(token: i64, handles: &[i64]) -> Operation {
    Operation::Wait(Wait {
        token,
        handles: handles.into(),
    })
}

fn pause(token: i64) -> Operation {
    Operation::Pause(Pause { token })
}

pub fn fail(token: i64, reason: &str) -> Operation {
    let reason = reason.into();
    Operation::Fail(Fail { token, reason })
}

pub fn answer_policy(token: i64, rules: &contracts::Rules) -> Operation {
    let rules = rules.encode_to_vec();
    Operation::PolicyResult(PolicyResult { token, rules })
}

fn policy(token: i64, name: &str, payload: &str, observation: bool) -> Transfer {
    Transfer::Policy(RunPolicy {
        token,
        name: name.into(),
        payload: payload.into(),
        observation,
        decision: false,
    })
}

fn handle(token: i64, handle: i64) -> Transfer {
    Transfer::Resume(Resume {
        token,
        handle: Some(handle),
        ..Default::default()
    })
}

fn results(token: i64, results: &[&str]) -> Transfer {
    Transfer::Resume(Resume {
        token,
        results: results.iter().map(|&result| result.into()).collect(),
        ..Default::default()
    })
}

fn unknown(token: i64, reason: &str) -> Transfer {
    Transfer::Resume(Resume {
        token,
        unknown: Some(reason.into()),
        ..Default::default()
    })
}

fn refused(token: i64, reason: &str, observation_failed: bool) -> Transfer {
    Transfer::Resume(Resume {
        token,
        refusal: Some(reason.into()),
        observation_failed,
        ..Default::default()
    })
}

fn done(value: &str) -> Option<Terminal> {
    Some(Terminal::Result(value.into()))
}

fn doubt(reason: &str) -> Option<Terminal> {
    Some(Terminal::Unknown(reason.into()))
}

fn answers(actions: Vec<Option<Terminal>>, observations: Vec<Option<Terminal>>) -> Operation {
    let all = |terminals: Vec<Option<Terminal>>| {
        let answers = terminals.into_iter().map(|terminal| Answer {
            acquired: false,
            terminal,
        });
        answers.collect()
    };
    receive(&pinned(Message::Values(Values {
        answers: all(actions),
        observations: all(observations),
        ..Default::default()
    })))
}

/// Rules that take these units, one rule term for each.
pub fn take(units: &[i64]) -> contracts::Rules {
    let terms = units.iter().map(|&times| contracts::Term {
        times,
        value: Some(contracts::term::Value::Used(contracts::Balance {
            name: "trucks".into(),
            key: "all".into(),
        })),
    });
    let check = contracts::Check {
        amount: Some(contracts::Amount {
            constant: -5,
            terms: terms.collect(),
        }),
        on_failure: contracts::check::Failure::Wait.into(),
        otherwise: vec![],
    };
    contracts::Rules {
        rules: vec![contracts::Rule {
            rule: Some(rule::Rule::Check(check)),
        }],
    }
}

fn declared(action: &str, kind: &str, rules: Option<contracts::Rules>) -> Site {
    Site::Declare(Declaration {
        action: action.into(),
        payload: ORDER.into(),
        kind: kind.into(),
        promote_after_ms: None,
        rules,
    })
}

fn group(effects: &[u32], observations: Vec<Query>) -> Site {
    Site::Fetch(Fetch {
        r#fn: "ship".into(),
        effects: effects.into(),
        observations,
        ..Default::default()
    })
}

fn query(name: &str, args: &str, rules: Option<contracts::Rules>) -> Query {
    Query {
        name: name.into(),
        args: args.into(),
        rules,
    }
}

const AWAIT: Transfer = Transfer::AwaitReply(super::proto::mz_workflows::host::AwaitReply {});

#[test]
fn a_shipment_quotes_books_suspends_and_replays() {
    let mut host = Host::serve(&shipping());
    let mut token = 0;
    for receipt in [None, done(r#""truck-o1""#)] {
        let (ship, quote, rules) = (token + 1, token + 2, token + 3);
        token = rules;
        host.expect(
            receive(&invoke("ship", ORDER)),
            vec![],
            run(ship, "ship", ORDER),
        );
        host.ask(call(ship, "quote", r#"["o1"]"#));
        host.expect(
            receive(&found(0, None)),
            vec![],
            run(quote, "quote", r#"["o1"]"#),
        );
        host.expect(complete(quote, "8"), vec![], resume(ship, Some("8")));

        host.expect(
            commit(ship, "book", ORDER),
            vec![],
            policy(rules, "book", ORDER, false),
        );
        // The policy spells the amount with two terms, and the fact has their sum.
        host.expect(
            answer_policy(rules, &take(&[1, 1])),
            vec![],
            handle(ship, 1),
        );
        let facts = vec![
            result("8"),
            declared("book", "commit", Some(take(&[2]))),
            group(&[3], vec![]),
        ];
        host.expect(wait(ship, &[1]), vec![batch(2, facts)], AWAIT);
        if receipt.is_none() {
            host.expect(answers(vec![None], vec![]), vec![], unwind(ship));
            host.rejects(wait(ship, &[1]), ship, rejected::Code::Stopped);
            let last = batch(5, vec![end(Outcome::Suspended(true))]);
            host.idle(unwound(ship), vec![last, finish(5)]);
        } else {
            let answer = answers(vec![receipt], vec![]);
            host.expect(answer, vec![], results(ship, &[r#""truck-o1""#]));
            let last = batch(5, vec![result(r#""truck-o1/8""#)]);
            host.idle(complete(ship, r#""truck-o1/8""#), vec![last, finish(5)]);
        }
    }
}

#[test]
fn a_group_asks_for_each_answer_once() {
    let mut host = start();
    host.expect(commit(1, "send", ORDER), vec![], handle(1, 1));
    host.expect(observe(1, "rate", r#"["EUR"]"#), vec![], handle(1, 2));
    host.expect(observe(1, "stock", r#"["EUR"]"#), vec![], handle(1, 3));
    host.expect(observe(1, "rate", r#"["EUR"]"#), vec![], handle(1, 4));
    // Only the observable with rules has a policy, and it runs once for both handles.
    let handles = [4, 1, 3, 2, 1];
    host.expect(
        wait(1, &handles),
        vec![],
        policy(2, "rate", r#"["EUR"]"#, true),
    );
    let empty = contracts::Rules::default();
    let queries = vec![
        query("rate", r#"["EUR"]"#, Some(empty.clone())),
        query("stock", r#"["EUR"]"#, None),
    ];
    let facts = vec![declared("send", "commit", None), group(&[1], queries)];
    host.expect(answer_policy(2, &empty), vec![batch(1, facts)], AWAIT);
    host.expect(
        answers(vec![done("\"r\"")], vec![done("7"), done("9")]),
        vec![],
        results(1, &["7", "\"r\"", "9", "7", "\"r\""]),
    );
    // Nothing is left to ask.
    host.expect(wait(1, &[3, 1]), vec![], results(1, &["9", "\"r\""]));
    host.expect(wait(1, &[]), vec![], results(1, &[]));
    host.idle(
        complete(1, "\"\""),
        vec![batch(3, vec![result("\"\"")]), finish(3)],
    );
}

#[test]
fn a_group_without_every_answer_counts_for_nothing() {
    let mut host = start();
    host.step(commit(1, "send", ORDER));
    host.step(observe(1, "stock", r#"["a"]"#));
    host.ask(wait(1, &[1, 2]));
    host.expect(answers(vec![done("\"r\"")], vec![None]), vec![], unwind(1));
    let last = batch(3, vec![end(Outcome::Suspended(true))]);
    host.idle(unwound(1), vec![last, finish(3)]);
}

#[test]
fn the_first_failure_in_argument_order_counts() {
    let mut host = start();
    host.step(commit(1, "send", ORDER));
    host.step(observe(1, "stock", r#"["a"]"#));
    host.ask(wait(1, &[2, 1]));
    let no = Some(Terminal::Refusal("closed".into()));
    host.expect(
        answers(vec![doubt("timed out")], vec![no]),
        vec![],
        refused(1, "closed", true),
    );
    // The callback has not looked at the unknown outcome yet.
    host.rejects(pause(1), 1, rejected::Code::UnexpectedInput);
    host.expect(wait(1, &[1, 2]), vec![], unknown(1, "timed out"));
    let last = batch(3, vec![end(Outcome::Paused(true))]);
    host.idle(pause(1), vec![last, finish(3)]);
}

#[test]
fn a_refused_or_caught_unknown_action_lets_the_call_go_on() {
    let no = Some(Terminal::Refusal("full".into()));
    for (answer, seen) in [
        (no, refused(1, "full", false)),
        (doubt("timed out"), unknown(1, "timed out")),
    ] {
        let mut host = start();
        host.step(commit(1, "send", ORDER));
        host.ask(wait(1, &[1]));
        host.expect(answers(vec![answer], vec![]), vec![], seen);
        let last = batch(3, vec![result("\"declined\"")]);
        host.idle(complete(1, "\"declined\""), vec![last, finish(3)]);
    }
}

#[test]
fn a_paused_child_unwinds_its_caller() {
    let mut host = start();
    host.ask(call(1, "acts", r#"["a"]"#));
    host.step(receive(&found(0, None)));
    host.expect(commit(2, "send", ORDER), vec![], handle(2, 1));
    host.ask(wait(2, &[1]));
    host.expect(
        answers(vec![doubt("lost")], vec![]),
        vec![],
        unknown(2, "lost"),
    );
    host.expect(pause(2), vec![], unwind(1));
    host.rejects(pause(1), 1, rejected::Code::Stopped);
    let ends = vec![end(Outcome::Paused(true)), end(Outcome::Suspended(true))];
    host.idle(unwound(1), vec![batch(4, ends), finish(5)]);
}

#[test]
fn a_child_that_raises_unwinds_its_caller() {
    let mut host = start();
    host.ask(call(1, "acts", r#"["a"]"#));
    host.step(receive(&found(0, None)));
    host.rejects(fail(1, "x"), 1, rejected::Code::InactiveToken);
    host.rejects(fail(2, ""), 2, rejected::Code::InvalidInput);
    host.expect(fail(2, &"x".repeat(1_001)), vec![], unwind(1));
    host.rejects(fail(1, "x"), 1, rejected::Code::Stopped);
    let ends = vec![
        end(Outcome::Failure("x".repeat(1_000))),
        end(Outcome::Suspended(true)),
    ];
    host.idle(unwound(1), vec![batch(2, ends), finish(3)]);
}

#[test]
fn a_policy_that_raises_ends_its_call() {
    let mut host = start();
    host.step(commit(1, "book", ORDER));
    host.rejects(fail(1, "x"), 1, rejected::Code::InactiveToken);
    host.expect(fail(2, "rules"), vec![], unwind(1));
    // Nothing of the request is left.
    let ends = vec![end(Outcome::Failure("rules".into()))];
    host.idle(unwound(1), vec![batch(1, ends), finish(1)]);
}

#[test]
fn a_hold_can_become_permanent() {
    let mut host = start();
    let hold = maintain(1, "book", Some(1_000));
    host.expect(hold, vec![], policy(2, "book", ORDER, false));
    host.expect(answer_policy(2, &take(&[1])), vec![], handle(1, 1));
    host.expect(
        maintain(1, "room", None),
        vec![],
        policy(3, "room", ORDER, false),
    );
    host.expect(answer_policy(3, &take(&[1])), vec![], handle(1, 2));
    let mut promoted = declared("book", "maintain", Some(take(&[1])));
    if let Site::Declare(declaration) = &mut promoted {
        declaration.promote_after_ms = Some(1_000);
    }
    let facts = vec![
        promoted,
        declared("room", "maintain", Some(take(&[1]))),
        result("\"\""),
    ];
    host.idle(complete(1, "\"\""), vec![batch(1, facts), finish(3)]);
}

#[test]
fn a_policy_has_control_until_it_returns_valid_rules() {
    use rejected::Code::{InactiveToken, InvalidInput, UnexpectedInput};
    let mut host = start();
    host.rejects(answer_policy(1, &take(&[1])), 1, UnexpectedInput);
    host.rejects(answer_policy(2, &take(&[1])), 2, InactiveToken);
    host.step(commit(1, "book", ORDER));
    for operation in [
        complete(1, "1"),
        wait(1, &[]),
        answer_policy(1, &take(&[1])),
    ] {
        host.rejects(operation, 1, InactiveToken);
    }
    host.rejects(complete(2, "1"), 2, UnexpectedInput);
    host.rejects(unwound(2), 2, UnexpectedInput);
    host.rejects(answers(vec![], vec![]), 0, UnexpectedInput);
    let mut unclear = take(&[1]);
    unclear.rules[0].rule = None;
    host.rejects(answer_policy(2, &unclear), 2, InvalidInput);
    host.rejects(answer_policy(2, &take(&[1_001])), 2, InvalidInput);
    for rules in [b"\xff".to_vec(), b"\x78\x01".to_vec()] {
        let result = Operation::PolicyResult(PolicyResult { token: 2, rules });
        host.rejects(result, 2, InvalidInput);
    }
    host.expect(answer_policy(2, &take(&[1])), vec![], handle(1, 1));
    host.rejects(answer_policy(2, &take(&[1])), 2, InactiveToken);
}

#[test]
fn an_invalid_request_stages_nothing() {
    use rejected::Code::{InvalidInput, NotGranted};
    let mut host = start();
    let promoted_commit = Operation::Declare(Declare {
        token: 1,
        action: "book".into(),
        target: ORDER.into(),
        maintain: false,
        promote_after_ms: Some(1),
    });
    for (operation, code) in [
        (commit(1, "room", ORDER), NotGranted),
        (commit(1, "other", ORDER), NotGranted),
        (maintain(1, "send", None), NotGranted),
        (maintain(1, "room", Some(1)), NotGranted),
        (promoted_commit, NotGranted),
        (maintain(1, "book", Some(0)), InvalidInput),
        (maintain(1, "book", Some(i64::MAX)), InvalidInput),
        // Only the runtime knows the target of a reversal.
        (
            commit(
                1,
                "book$compensate",
                r#"{"operation":"a","receipt":"b","target":"c"}"#,
            ),
            NotGranted,
        ),
        (commit(1, "send", r#"{"id":"o1"}"#), InvalidInput),
        (commit(1, "send", r#"{"id":"o1","boxes":2}"#), InvalidInput),
        (commit(1, "send", r#"{"boxes":2,"id":""}"#), InvalidInput),
        (observe(1, "other", r#"["a"]"#), NotGranted),
        (observe(1, "stock", "[1]"), InvalidInput),
        (wait(1, &[1]), InvalidInput),
        (wait(1, &[0; 4097]), InvalidInput),
        (pause(1), rejected::Code::UnexpectedInput),
    ] {
        host.rejects(operation, 1, code);
    }
    host.idle(
        complete(1, "1"),
        vec![batch(1, vec![result("1")]), finish(1)],
    );
}

#[test]
fn a_handle_belongs_to_its_call() {
    let mut host = start();
    host.step(commit(1, "send", ORDER));
    host.ask(call(1, "acts", r#"["a"]"#));
    host.step(receive(&found(0, None)));
    host.rejects(wait(2, &[1]), 2, rejected::Code::InvalidInput);
    host.expect(commit(2, "send", ORDER), vec![], handle(2, 2));
    host.step(complete(2, "1"));
    host.rejects(wait(1, &[2]), 1, rejected::Code::InvalidInput);
    host.ask(wait(1, &[1]));
}

#[test]
fn a_group_reply_has_one_answer_for_each_member() {
    for reply in [
        answers(vec![], vec![]),
        answers(vec![done("1"), done("2")], vec![]),
        answers(vec![], vec![done("1")]),
        receive(&found(0, Some("1"))),
    ] {
        let mut host = start();
        host.step(commit(1, "send", ORDER));
        host.ask(wait(1, &[1]));
        host.closes(reply, closed::Code::ProtocolError, true);
    }
}

fn freeze(token: i64, function: &str) -> Operation {
    Operation::Call(Call {
        token,
        r#fn: function.into(),
        args: r#"["a"]"#.into(),
        freeze: true,
    })
}

#[test]
fn a_frozen_answer_counts_once_it_is_sealed() {
    let sealed = |result: Option<&str>| {
        receive(&pinned(Message::Found(Found {
            result: result.map(Into::into),
            sealed: true,
            reference: None,
        })))
    };
    let mut host = start();
    let Site::Lookup(asked) = host.ask(freeze(1, "quote")) else {
        panic!("expected a lookup");
    };
    assert!(asked.step);
    host.expect(sealed(Some("4")), vec![], resume(1, Some("4")));
    // A live call of the same question is another request, and so is a second freeze.
    host.ask(call(1, "quote", r#"["a"]"#));
    host.expect(receive(&found(1, Some("5"))), vec![], resume(1, Some("5")));
    host.ask(freeze(1, "quote"));
    host.closes(sealed(None), closed::Code::ProtocolError, true);

    // The answer of a live hit and of a call that runs now are not sealed yet.
    let last = |first| vec![batch(first, vec![end(Outcome::Step(true))]), finish(first)];
    let mut host = start();
    host.ask(freeze(1, "quote"));
    host.expect(receive(&found(0, Some("4"))), vec![], unwind(1));
    host.idle(unwound(1), last(2));

    let mut host = start();
    host.ask(freeze(1, "quote"));
    host.step(receive(&found(0, None)));
    host.expect(complete(2, "4"), vec![], unwind(1));
    let ends = vec![result("4"), end(Outcome::Step(true))];
    host.idle(unwound(1), vec![batch(2, ends), finish(3)]);

    start().rejects(freeze(1, "acts"), 1, rejected::Code::NotGranted);
}

#[test]
fn damaged_requests_never_reach_a_defect() {
    let script = vec![
        receive(&invoke("ship", ORDER)),
        commit(1, "book", ORDER),
        answer_policy(2, &take(&[1])),
        observe(1, "rate", r#"["a"]"#),
        wait(1, &[1, 2]),
        answer_policy(3, &take(&[1])),
        answers(vec![doubt("lost")], vec![done("7")]),
        pause(1),
    ];
    survives_damage(&shipping(), script);
}

#[test]
fn a_session_can_stop_at_a_policy() {
    for (reason, code, reported) in [
        (Reason::Cancelled, closed::Code::Cancelled, false),
        (Reason::HostFailed, closed::Code::HostFailed, true),
    ] {
        let mut host = start();
        host.step(commit(1, "book", ORDER));
        host.closes(abort(reason.into()), code, reported);
        host.closes(answer_policy(2, &take(&[1])), code, false);
    }
}
