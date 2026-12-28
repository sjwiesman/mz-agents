//! Script a session as a host and a runtime would, with serialized messages alone.

use mz_sdk_core::Session;
use prost::Message as _;

#[path = "session/decision.rs"]
mod decision;
#[path = "session/effects.rs"]
mod effects;
#[path = "session/provider.rs"]
mod provider;

#[allow(dead_code, clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_includes.rs"));
}

use proto::mz_workflows::host::{
    Abort, Call, Closed, Complete, Input, Introduce, Output, Read, Rejected, Resume, Run, Unwind,
    Unwound, abort::Reason, closed, input::Operation, output::Transfer, rejected,
};
use proto::mz_workflows_contracts as contracts;
use proto::mz_workflows_contracts::protocol::{
    Act, AssignmentId, Batch, End, Fact, Fetch, Finish, Found, Frame, Invoke, Leave, Lookup,
    Reference, Values, end::Outcome, fact::Site, frame::Message,
};

const MAX_FRAME: usize = 8 << 20;

// The runtime

fn artifact() -> contracts::Application {
    use contracts::function::Kind;
    use contracts::r#type::Kind as Shape;
    let text = || contracts::Type {
        kind: Some(Shape::Text(Default::default())),
    };
    let schema = |root| {
        Some(contracts::Schema {
            root: Some(root),
            definitions: vec![],
        })
    };
    let function = |name: &str, kind: Kind, views: &[&str], calls: &[&str]| contracts::Function {
        name: name.into(),
        kind: Some(kind),
        result: schema(text()),
        views: views.iter().map(|&name| name.into()).collect(),
        calls: calls.iter().map(|&name| name.into()).collect(),
        ..Default::default()
    };
    let over = || "a.rows".to_owned();
    let mut root = function(
        "root",
        Kind::Workflow(contracts::Workflow { over: over() }),
        &["a.rows"],
        &["child"],
    );
    root.outputs = vec!["made".into()];
    contracts::Application {
        version: 1,
        build: "test".into(),
        views: vec![contracts::View {
            name: over(),
            key_column: "id".into(),
            row: schema(contracts::Type {
                kind: Some(Shape::Record(contracts::Record {
                    fields: vec![contracts::Field {
                        name: "id".into(),
                        r#type: Some(text()),
                    }],
                })),
            }),
            ..Default::default()
        }],
        functions: vec![
            function(
                "child",
                Kind::Compute(contracts::Compute {
                    args: schema(contracts::Type {
                        kind: Some(Shape::Tuple(contracts::Tuple {
                            items: vec![text()],
                        })),
                    }),
                }),
                &["a.rows"],
                &["child"],
            ),
            function(
                "made",
                Kind::Decision(contracts::Decision {
                    over: over(),
                    ..Default::default()
                }),
                &[],
                &[],
            ),
            root,
        ],
        ..Default::default()
    }
}

fn pinned(message: Message) -> Frame {
    Frame {
        id: "job".into(),
        assignment: Some(AssignmentId { slot: 1, epoch: 10 }),
        message: Some(message),
    }
}

fn invoke(function: &str, args: &str) -> Frame {
    pinned(Message::Invoke(Invoke {
        owner: "root:A".into(),
        r#fn: function.into(),
        args: args.into(),
    }))
}

fn values(read_id: u32, payload: Option<&str>) -> Frame {
    pinned(Message::Values(Values {
        read_id,
        payload: payload.map(Into::into),
        ..Default::default()
    }))
}

fn blocked() -> Frame {
    pinned(Message::Values(Values {
        read_id: 1,
        blocked: true,
        ..Default::default()
    }))
}

fn reference(position: u32) -> Reference {
    Reference {
        position,
        occurrence: format!("at {position}"),
    }
}

fn found(position: u32, result: Option<&str>) -> Frame {
    pinned(Message::Found(Found {
        reference: Some(reference(position)),
        result: result.map(Into::into),
        sealed: false,
    }))
}

// What the worker sends

fn batch(first: u64, sites: Vec<Site>) -> Frame {
    let facts = sites.into_iter().map(|site| Fact { site: Some(site) });
    pinned(Message::Batch(Batch {
        first,
        facts: facts.collect(),
    }))
}

fn finish(count: u64) -> Frame {
    pinned(Message::Finish(Finish { count }))
}

fn end(outcome: Outcome) -> Site {
    Site::End(End {
        outcome: Some(outcome),
    })
}

fn result(value: &str) -> Site {
    end(Outcome::Result(value.into()))
}

fn fetch(function: &str, source: &str, key: &str) -> Site {
    Site::Fetch(Fetch {
        r#fn: function.into(),
        source: source.into(),
        key: key.into(),
        ..Default::default()
    })
}

fn lookup(caller: &str, function: &str, args: &str) -> Site {
    Site::Lookup(Lookup {
        caller: caller.into(),
        r#fn: function.into(),
        args: args.into(),
        step: false,
    })
}

// The transfers

fn run(token: i64, function: &str, args: &str) -> Transfer {
    Transfer::Run(Run {
        token,
        r#fn: function.into(),
        args: args.into(),
    })
}

fn resume(token: i64, value: Option<&str>) -> Transfer {
    Transfer::Resume(Resume {
        token,
        value: value.map(Into::into),
        ..Default::default()
    })
}

fn unwind(token: i64) -> Transfer {
    Transfer::Unwind(Unwind { token })
}

// The host

fn read(token: i64, source: &str, key: &str) -> Operation {
    Operation::Read(Read {
        token,
        source: source.into(),
        key: key.into(),
        required: false,
    })
}

fn require(token: i64, source: &str, key: &str) -> Operation {
    Operation::Read(Read {
        token,
        source: source.into(),
        key: key.into(),
        required: true,
    })
}

fn call(token: i64, function: &str, args: &str) -> Operation {
    Operation::Call(Call {
        token,
        r#fn: function.into(),
        args: args.into(),
        freeze: false,
    })
}

fn complete(token: i64, result: &str) -> Operation {
    Operation::Complete(Complete {
        token,
        result: result.into(),
    })
}

fn unwound(token: i64) -> Operation {
    Operation::Unwound(Unwound { token })
}

fn abort(reason: i32) -> Operation {
    Operation::Abort(Abort { reason })
}

fn receive(frame: &Frame) -> Operation {
    Operation::Frame(frame.encode_to_vec())
}

fn decode(output: &[u8]) -> (Vec<Frame>, Transfer) {
    let output = Output::decode(output).unwrap();
    let frames = output.frames.iter().map(|raw| {
        assert!(raw.len() <= MAX_FRAME);
        Frame::decode(raw.as_slice()).unwrap()
    });
    (frames.collect(), output.transfer.expect("a transfer"))
}

struct Host(Session);

impl Host {
    fn open() -> Self {
        Self::serve(&artifact())
    }

    fn serve(app: &contracts::Application) -> Self {
        let (session, output) = Session::open(&app.encode_to_vec());
        let (frames, transfer) = decode(&output);
        let Some(Message::Hello(hello)) = &frames[0].message else {
            panic!("expected a hello");
        };
        assert_eq!(
            (frames.len(), hello.version, hello.manifest.len()),
            (1, 8, 64)
        );
        assert!(matches!(transfer, Transfer::Idle(_)));
        Self(session.unwrap())
    }

    /// A session whose assigned call has token 1 and is in control.
    fn start() -> Self {
        let mut host = Self::open();
        host.expect(receive(&invoke("root", "{}")), vec![], run(1, "root", "{}"));
        host
    }

    fn step(&mut self, operation: Operation) -> (Vec<Frame>, Transfer) {
        let input = Input {
            operation: Some(operation),
            call_budget: None,
        };
        decode(&self.0.step(&input.encode_to_vec()))
    }

    #[track_caller]
    fn expect(&mut self, operation: Operation, frames: Vec<Frame>, transfer: Transfer) {
        assert_eq!(self.step(operation), (frames, transfer));
    }

    /// Ask the runtime, and return the only fact that asks.
    #[track_caller]
    fn ask(&mut self, operation: Operation) -> Site {
        let (mut frames, transfer) = self.step(operation);
        assert!(matches!(transfer, Transfer::AwaitReply(_)), "{transfer:?}");
        let Some(Message::Batch(mut batch)) = frames.pop().unwrap().message else {
            panic!("expected a batch");
        };
        batch.facts.pop().unwrap().site.unwrap()
    }

    #[track_caller]
    fn idle(&mut self, operation: Operation, frames: Vec<Frame>) {
        let (sent, transfer) = self.step(operation);
        assert_eq!(sent, frames);
        assert!(matches!(transfer, Transfer::Idle(_)), "{transfer:?}");
    }

    #[track_caller]
    fn rejects(&mut self, operation: Operation, token: i64, code: rejected::Code) {
        let (frames, transfer) = self.step(operation);
        assert!(frames.is_empty());
        let Transfer::Rejected(rejected) = transfer else {
            panic!("expected {code:?}, got {transfer:?}");
        };
        assert_eq!((rejected.token, rejected.code()), (token, code));
    }

    /// Expect the end of the session, and that it stays closed. `reported` is whether the runtime hears of it.
    #[track_caller]
    fn closes(&mut self, operation: Operation, code: closed::Code, reported: bool) {
        let (frames, transfer) = self.step(operation);
        let Transfer::Closed(closed) = &transfer else {
            panic!("expected {code:?}, got {transfer:?}");
        };
        assert_eq!(closed.code(), code);
        let failure = pinned(Message::Failure(closed.message.clone()));
        assert_eq!(frames, if reported { vec![failure] } else { vec![] });
        for late in [
            complete(1, "1"),
            unwound(1),
            receive(&invoke("root", "{}")),
            abort(Reason::HostFailed.into()),
        ] {
            self.expect(late, vec![], transfer.clone());
        }
        assert_eq!(decode(&self.0.step(b"\xff")), (vec![], transfer));
    }
}

#[test]
fn a_session_can_move_between_threads() {
    fn check<T: Send + Sync>() {}
    check::<Session>();
}

#[test]
fn a_nested_call_runs_once_and_a_repeat_cites_it() {
    let mut host = Host::start();
    let first = batch(1, vec![lookup("root", "child", "[1]")]);
    host.expect(
        call(1, "child", "[1]"),
        vec![first],
        Transfer::AwaitReply(Default::default()),
    );
    host.expect(receive(&found(0, None)), vec![], run(2, "child", "[1]"));
    let second = batch(2, vec![fetch("child", "a.rows", "k")]);
    host.expect(
        read(2, "a.rows", "k"),
        vec![second],
        Transfer::AwaitReply(Default::default()),
    );
    host.expect(receive(&values(1, Some("4"))), vec![], resume(2, Some("4")));
    host.expect(complete(2, "4"), vec![], resume(1, Some("4")));
    host.expect(call(1, "child", "[1]"), vec![], resume(1, Some("4")));
    let last = vec![result("4"), Site::Repeat(reference(0)), result("8")];
    host.idle(complete(1, "8"), vec![batch(3, last), finish(5)]);

    // The next job counts its facts from one, and has new tokens and an empty memory.
    host.expect(receive(&invoke("root", "{}")), vec![], run(3, "root", "{}"));
    host.rejects(complete(1, "8"), 1, rejected::Code::InactiveToken);
    assert_eq!(
        host.ask(call(3, "child", "[1]")),
        lookup("root", "child", "[1]")
    );
    // A hit runs nothing.
    host.expect(receive(&found(0, Some("4"))), vec![], resume(3, Some("4")));
    host.idle(
        complete(3, "4"),
        vec![batch(2, vec![result("4")]), finish(2)],
    );
}

#[test]
fn a_missing_row_differs_from_null_and_both_are_remembered() {
    let mut host = Host::start();
    assert_eq!(
        host.ask(read(1, "a.rows", "k")),
        fetch("root", "a.rows", "k")
    );
    host.expect(receive(&values(1, None)), vec![], resume(1, None));
    assert_eq!(host.ask(read(1, "@made", "k")), fetch("root", "@made", "k"));
    host.expect(
        receive(&values(2, Some("null"))),
        vec![],
        resume(1, Some("null")),
    );
    host.expect(read(1, "a.rows", "k"), vec![], resume(1, None));
    host.expect(read(1, "@made", "k"), vec![], resume(1, Some("null")));
    let last = vec![Site::Reread(1), Site::Reread(2), result("1")];
    host.idle(complete(1, "1"), vec![batch(3, last), finish(5)]);
}

#[test]
fn each_scope_remembers_the_128_newest_answers() {
    let mut host = Host::start();
    for i in 0..128 {
        host.ask(read(1, "a.rows", &i.to_string()));
        host.step(receive(&values(i + 1, None)));
        host.ask(call(1, "child", &format!("[{i}]")));
        host.step(receive(&found(i, Some("0"))));
    }
    // A use does not make an answer newer, so the next one still replaces the oldest.
    host.expect(read(1, "a.rows", "0"), vec![], resume(1, None));
    host.step(call(1, "child", "[0]"));
    host.ask(read(1, "a.rows", "128"));
    host.step(receive(&values(129, None)));
    host.ask(call(1, "child", "[128]"));
    host.step(receive(&found(128, Some("0"))));
    host.expect(read(1, "a.rows", "1"), vec![], resume(1, None));
    host.expect(call(1, "child", "[1]"), vec![], resume(1, Some("0")));
    host.ask(read(1, "a.rows", "0"));
    host.step(receive(&values(130, None)));
    host.ask(call(1, "child", "[0]"));
    // A child does not see what its caller remembers.
    host.expect(receive(&found(130, None)), vec![], run(2, "child", "[0]"));
    host.ask(read(2, "a.rows", "0"));
}

#[test]
fn a_blocked_row_unwinds_every_call() {
    let mut host = Host::start();
    host.ask(call(1, "child", "[1]"));
    host.step(receive(&found(0, None)));
    host.ask(read(2, "a.rows", "k"));
    host.expect(receive(&blocked()), vec![], unwind(2));
    // User code that catches the unwinding can do nothing else.
    for operation in [
        read(2, "a.rows", "k"),
        call(2, "child", "[2]"),
        complete(2, "1"),
    ] {
        host.rejects(operation, 2, rejected::Code::Stopped);
    }
    host.rejects(read(2, "b.rows", "k"), 2, rejected::Code::Stopped);
    host.rejects(unwound(1), 1, rejected::Code::InactiveToken);
    host.expect(unwound(2), vec![], unwind(1));
    host.rejects(unwound(2), 2, rejected::Code::InactiveToken);
    host.rejects(complete(1, "1"), 1, rejected::Code::Stopped);
    let ends = vec![end(Outcome::Suspended(true)), end(Outcome::Suspended(true))];
    host.idle(unwound(1), vec![batch(3, ends), finish(4)]);
}

#[test]
fn a_required_row_that_exists_is_an_ordinary_read() {
    let mut host = Host::start();
    let asked = fetch("root", "a.rows", "k");
    assert_eq!(host.ask(require(1, "a.rows", "k")), asked);
    // A row with the value null is there.
    let null = Some("null");
    host.expect(receive(&values(1, null)), vec![], resume(1, null));
    host.expect(require(1, "a.rows", "k"), vec![], resume(1, null));
    let last = vec![Site::Reread(1), result("1")];
    host.idle(complete(1, "1"), vec![batch(2, last), finish(3)]);
}

#[test]
fn a_required_row_that_is_missing_unwinds_every_call() {
    // The callback can know from an earlier read that there is none. It asks nothing then.
    for known in [false, true] {
        let mut host = Host::start();
        host.ask(call(1, "child", "[1]"));
        host.step(receive(&found(0, None)));
        if known {
            host.ask(read(2, "a.rows", "k"));
            host.expect(receive(&values(1, None)), vec![], resume(2, None));
            host.expect(require(2, "a.rows", "k"), vec![], unwind(2));
        } else {
            host.ask(require(2, "a.rows", "k"));
            host.expect(receive(&values(1, None)), vec![], unwind(2));
        }
        // User code that catches the unwinding can do nothing else.
        for operation in [
            read(2, "a.rows", "k"),
            require(2, "a.rows", "other"),
            complete(2, "1"),
        ] {
            host.rejects(operation, 2, rejected::Code::Stopped);
        }
        host.expect(unwound(2), vec![], unwind(1));
        let mut ends = vec![end(Outcome::Missing(true)), end(Outcome::Suspended(true))];
        if known {
            ends.insert(0, Site::Reread(1));
        }
        let count = 2 + ends.len() as u64;
        host.idle(unwound(1), vec![batch(3, ends), finish(count)]);
    }
}

#[test]
fn a_required_row_that_is_blocked_suspends_like_any_other() {
    let mut host = Host::start();
    host.ask(require(1, "a.rows", "k"));
    host.expect(receive(&blocked()), vec![], unwind(1));
    let last = vec![end(Outcome::Suspended(true))];
    host.idle(unwound(1), vec![batch(2, last), finish(2)]);
}

#[test]
fn the_budget_ends_in_a_gap() {
    let mut host = Host::start();
    // Calls that end count as much as those on the stack.
    for i in 0..128 {
        host.ask(call(1, "child", &format!("[{i}]")));
        let child = i64::from(i) + 2;
        host.expect(
            receive(&found(i, None)),
            vec![],
            run(child, "child", &format!("[{i}]")),
        );
        host.step(complete(child, "0"));
    }
    // An answer that the runtime already has is free.
    host.ask(call(1, "child", "[128]"));
    host.expect(
        receive(&found(128, Some("0"))),
        vec![],
        resume(1, Some("0")),
    );
    host.ask(call(1, "child", "[129]"));
    host.expect(receive(&found(129, None)), vec![], unwind(1));
    let ends = vec![end(Outcome::Gap(true)), end(Outcome::Suspended(true))];
    host.idle(unwound(1), vec![batch(259, ends), finish(260)]);

    // The next job has the whole budget again. No call ran for the gap, so it used no token.
    host.expect(
        receive(&invoke("root", "{}")),
        vec![],
        run(130, "root", "{}"),
    );
    host.ask(call(130, "child", "[1]"));
    host.expect(receive(&found(0, None)), vec![], run(131, "child", "[1]"));
}

#[test]
fn a_rejected_input_changes_nothing() {
    use rejected::Code::{InactiveToken, InvalidInput, NotGranted, UnexpectedInput};
    let mut host = Host::open();
    host.rejects(complete(1, "1"), 1, UnexpectedInput);
    host.rejects(unwound(1), 1, UnexpectedInput);
    host.step(receive(&invoke("root", "{}")));

    // Field 1000 is far above the known operations.
    let unknown_operation = b"\xc2\x3e\x00";
    for raw in [&b""[..], b"\xff", unknown_operation] {
        let (frames, transfer) = decode(&host.0.step(raw));
        assert!(frames.is_empty());
        assert!(matches!(
            transfer,
            Transfer::Rejected(Rejected { token: 0, code, .. }) if code == i32::from(InvalidInput)
        ));
    }
    host.rejects(receive(&values(1, None)), 0, UnexpectedInput);
    host.rejects(unwound(1), 1, UnexpectedInput);
    for token in [-1, 0, 2, i64::MAX] {
        host.rejects(read(token, "a.rows", "k"), token, InactiveToken);
        host.rejects(unwound(token), token, InactiveToken);
    }
    for source in ["", "@", "made", "@child", "@a.rows", "b.rows"] {
        host.rejects(read(1, source, "k"), 1, NotGranted);
    }
    for function in ["", "root", "made", "other"] {
        host.rejects(call(1, function, "[]"), 1, NotGranted);
    }

    host.ask(read(1, "a.rows", "k"));
    for operation in [
        read(1, "a.rows", "k"),
        call(1, "child", "[]"),
        complete(1, "1"),
    ] {
        host.rejects(operation, 1, UnexpectedInput);
    }
    host.step(receive(&values(1, None)));
    // Only the fetch and the end count.
    host.idle(
        complete(1, "1"),
        vec![batch(2, vec![result("1")]), finish(2)],
    );
}

#[test]
fn a_bad_reply_ends_the_job() {
    let ask_row = || read(1, "a.rows", "k");
    let ask_call = || call(1, "child", "[1]");
    let bare = |result: Option<&str>, reference: Option<Reference>| {
        pinned(Message::Found(Found {
            result: result.map(Into::into),
            reference,
            sealed: false,
        }))
    };
    let mut other_id = values(1, None);
    other_id.id = "other".into();
    let mut other_slot = values(1, None);
    other_slot.assignment = Some(AssignmentId { slot: 2, epoch: 10 });
    let mut other_epoch = values(1, None);
    other_epoch.assignment = Some(AssignmentId { slot: 1, epoch: 11 });
    let mut no_assignment = values(1, None);
    no_assignment.assignment = None;
    let mut no_message = values(1, None);
    no_message.message = None;
    let mut sealed = found(0, Some("4"));
    if let Some(Message::Found(found)) = &mut sealed.message {
        found.sealed = true;
    }

    for (ask, reply) in [
        (ask_row(), other_id),
        (ask_row(), other_slot),
        (ask_row(), other_epoch),
        (ask_row(), no_assignment),
        (ask_row(), no_message),
        (ask_row(), found(0, None)),
        (ask_row(), invoke("root", "{}")),
        (ask_call(), values(1, None)),
        (ask_call(), sealed),
        (ask_call(), bare(None, None)),
        (ask_call(), bare(Some("4"), None)),
        (ask_call(), bare(Some("4"), Some(Reference::default()))),
    ] {
        let mut host = Host::start();
        host.ask(ask);
        host.closes(receive(&reply), closed::Code::ProtocolError, true);
    }
    let mut host = Host::start();
    host.ask(ask_row());
    host.closes(
        Operation::Frame(b"\xff".into()),
        closed::Code::ProtocolError,
        true,
    );
}

#[test]
fn a_bad_assignment_ends_the_session() {
    use closed::Code::ProtocolError;
    let unassigned = |assignment| Frame {
        assignment,
        ..invoke("root", "{}")
    };
    for frame in [
        Frame::default(),
        values(1, None),
        unassigned(None),
        unassigned(Some(AssignmentId { slot: 0, epoch: 10 })),
        unassigned(Some(AssignmentId { slot: 1, epoch: 0 })),
        unassigned(Some(AssignmentId { slot: 1, epoch: -1 })),
    ] {
        Host::open().closes(receive(&frame), ProtocolError, false);
    }
    Host::open().closes(Operation::Frame(b"\xff".into()), ProtocolError, false);
    Host::open().closes(receive(&invoke("other", "{}")), ProtocolError, true);
    let act = pinned(Message::Act(Act::default()));
    Host::open().closes(receive(&act), ProtocolError, true);
}

#[test]
fn a_function_cannot_wait_for_itself() {
    let mut host = Host::start();
    host.ask(call(1, "child", "[1]"));
    host.step(receive(&found(0, None)));
    host.ask(call(2, "child", "[2]"));
    host.expect(receive(&found(0, None)), vec![], run(3, "child", "[2]"));
    host.ask(call(3, "child", "[1]"));
    host.closes(receive(&found(0, None)), closed::Code::RecursiveCall, true);
}

#[test]
fn an_abort_ends_the_session_in_every_state() {
    let steps = || {
        [
            receive(&invoke("root", "{}")),
            call(1, "child", "[1]"),
            receive(&found(0, None)),
            read(2, "a.rows", "k"),
            receive(&blocked()),
            unwound(2),
            unwound(1),
        ]
    };
    for count in 0..=steps().len() {
        let is_open = (1..steps().len()).contains(&count);
        for (reason, code, reported) in [
            (Reason::Cancelled.into(), closed::Code::Cancelled, false),
            (Reason::HostFailed.into(), closed::Code::HostFailed, is_open),
            (
                Reason::Unspecified.into(),
                closed::Code::HostFailed,
                is_open,
            ),
            (99, closed::Code::HostFailed, is_open),
        ] {
            let mut host = Host::open();
            for operation in steps().into_iter().take(count) {
                let (_, transfer) = host.step(operation);
                assert!(!matches!(
                    transfer,
                    Transfer::Rejected(_) | Transfer::Closed(_)
                ));
            }
            host.closes(abort(reason), code, reported);
        }
    }
}

#[test]
fn full_batches_go_out_in_order() {
    let mut host = Host::start();
    host.ask(read(1, "a.rows", "k"));
    host.step(receive(&values(1, None)));
    for _ in 0..64 {
        host.expect(read(1, "a.rows", "k"), vec![], resume(1, None));
    }
    let full = batch(2, vec![Site::Reread(1); 64]);
    host.expect(read(1, "a.rows", "k"), vec![full], resume(1, None));
    let last = vec![Site::Reread(1), result("1")];
    host.idle(complete(1, "1"), vec![batch(66, last), finish(67)]);

    // Two facts that are too large together, in one step.
    let mut host = Host::start();
    let (value, args) = ("1".repeat(40_000), format!("[{}]", "2".repeat(30_000)));
    host.ask(call(1, "child", "[1]"));
    host.step(receive(&found(0, None)));
    host.expect(complete(2, &value), vec![], resume(1, Some(&value)));
    let frames = vec![
        batch(2, vec![result(&value)]),
        batch(3, vec![lookup("root", "child", &args)]),
    ];
    host.expect(
        call(1, "child", &args),
        frames,
        Transfer::AwaitReply(Default::default()),
    );
}

#[test]
fn a_job_has_limits() {
    let large = "1".repeat(MAX_FRAME);
    Host::start().closes(complete(1, &large), closed::Code::LimitExceeded, true);
    Host::start().closes(call(1, "child", &large), closed::Code::LimitExceeded, true);
    let mut host = Host::start();
    host.ask(read(1, "a.rows", "k"));
    host.closes(
        receive(&values(1, Some(&large))),
        closed::Code::LimitExceeded,
        true,
    );
    Host::open().closes(
        receive(&invoke("root", &large)),
        closed::Code::LimitExceeded,
        false,
    );

    let mut host = Host::start();
    host.ask(read(1, "a.rows", "k"));
    host.step(receive(&values(1, None)));
    for _ in 1..1 << 18 {
        let (_, transfer) = host.step(read(1, "a.rows", "k"));
        assert_eq!(transfer, resume(1, None));
    }
    host.closes(read(1, "a.rows", "k"), closed::Code::LimitExceeded, true);
}

#[test]
fn an_artifact_has_to_be_canonical_and_complete() {
    let valid = artifact().encode_to_vec();
    let changed = |change: fn(&mut contracts::Application)| {
        let mut app = artifact();
        change(&mut app);
        app.encode_to_vec()
    };
    for raw in [
        vec![],
        b"\xff".to_vec(),
        valid[..valid.len() - 1].to_vec(),
        // An unknown field, and a second value for a known one.
        [&valid[..], b"\x7a\x00"].concat(),
        [&valid[..], b"\x08\x01"].concat(),
        changed(|app| app.version = 2),
        changed(|app| app.build.clear()),
        changed(|app| app.functions.reverse()),
        changed(|app| app.functions[1] = app.functions[0].clone()),
        changed(|app| app.functions[0].kind = None),
        changed(|app| app.functions[0].calls = vec!["other".into()]),
        changed(|app| app.functions[0].calls = vec!["root".into()]),
    ] {
        let (session, output) = Session::open(&raw);
        assert!(session.is_none());
        let (frames, transfer) = decode(&output);
        assert!(frames.is_empty());
        assert!(matches!(
            transfer,
            Transfer::Closed(Closed { code, .. }) if code == i32::from(closed::Code::InvalidArtifact)
        ));
    }
}

/// Every prefix of the bytes, and every copy with one bit flipped.
fn damaged(valid: &[u8]) -> Vec<Vec<u8>> {
    let mut all: Vec<Vec<u8>> = (0..valid.len()).map(|end| valid[..end].to_vec()).collect();
    for position in 0..valid.len() {
        for bit in 0..8 {
            let mut raw = valid.to_vec();
            raw[position] ^= 1 << bit;
            all.push(raw);
        }
    }
    all
}

fn check_no_defect(output: &[u8]) {
    if let (_, Transfer::Closed(closed)) = decode(output) {
        assert_ne!(closed.code(), closed::Code::Internal);
    }
}

/// Damage each input in turn, and go on with the rest as if nothing had happened.
fn survives_damage(app: &contracts::Application, script: Vec<Operation>) {
    let artifact = app.encode_to_vec();
    let script: Vec<_> = script
        .into_iter()
        .map(|operation| {
            let operation = Some(operation);
            Input {
                operation,
                call_budget: None,
            }
            .encode_to_vec()
        })
        .collect();
    for (position, valid) in script.iter().enumerate() {
        for raw in damaged(valid) {
            let mut session = Session::open(&artifact).0.unwrap();
            for input in &script[..position] {
                session.step(input);
            }
            check_no_defect(&session.step(&raw));
            for input in &script[position..] {
                check_no_defect(&session.step(input));
            }
        }
    }
}

#[test]
fn damaged_bytes_never_reach_a_defect() {
    for raw in damaged(&artifact().encode_to_vec()) {
        check_no_defect(&Session::open(&raw).1);
    }
    let script = vec![
        receive(&invoke("root", "{}")),
        call(1, "child", "[1]"),
        receive(&found(0, None)),
        read(2, "a.rows", "k"),
        receive(&values(1, Some("4"))),
        complete(2, "4"),
    ];
    survives_damage(&artifact(), script);
}

#[test]
fn a_worker_can_say_which_code_it_runs_before_the_first_frame() {
    let introduce = |code: &str| {
        Operation::Introduce(Introduce {
            language: "rust".into(),
            code: code.into(),
        })
    };
    let mut host = Host::open();
    // The last one counts, because the host sends only one hello.
    for code in ["a", "b"] {
        let (frames, transfer) = host.step(introduce(code));
        let [frame] = &frames[..] else {
            panic!("expected one frame");
        };
        let Some(Message::Hello(hello)) = &frame.message else {
            panic!("expected a hello");
        };
        assert_eq!(
            (hello.language.as_str(), hello.code.as_str()),
            ("rust", code)
        );
        assert_eq!((hello.version, hello.manifest.len()), (8, 64));
        assert!(matches!(transfer, Transfer::Idle(_)));
    }
    host.expect(receive(&invoke("root", "{}")), vec![], run(1, "root", "{}"));
    let (_, transfer) = host.step(introduce("c"));
    assert!(matches!(transfer, Transfer::Rejected(_)), "{transfer:?}");
}

#[test]
fn a_worker_asks_for_its_farewell_between_jobs() {
    let ask = || Operation::Leave(proto::mz_workflows::host::Leave {});
    let mut host = Host::open();
    let farewell = Frame {
        message: Some(Message::Leave(Leave {})),
        ..Default::default()
    };
    // It changes nothing, so the host can ask before the first job and send the frame much later.
    for _ in 0..2 {
        let (frames, transfer) = host.step(ask());
        assert_eq!(frames, vec![farewell.clone()]);
        assert!(matches!(transfer, Transfer::Idle(_)));
    }
    host.expect(receive(&invoke("root", "{}")), vec![], run(1, "root", "{}"));
    let (frames, transfer) = host.step(ask());
    assert!(frames.is_empty());
    assert!(matches!(transfer, Transfer::Rejected(_)), "{transfer:?}");
}
