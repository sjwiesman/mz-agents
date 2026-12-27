//! The connection of a worker process, played against a scripted runtime.
//!
//! tests/runtime/test_packets.py lets this end talk to the real other one.

use mz_sdk_core::Link;
use prost::Message as _;

#[allow(dead_code, clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_includes.rs"));
}

use proto::mz_workflows::host::{
    Carried, LinkInput, LinkOutput, Next, link_input::Input, link_output::Output,
};
use proto::mz_workflows_contracts::protocol::{Cause, Data, Ended, Packet, packet::Kind};

const PIECE: usize = 64 << 10;
const WINDOW: usize = 1 << 20;
const MAX_FRAME: usize = 8 << 20;

fn step(link: &mut Link, input: Input) -> Output {
    let input = LinkInput { input: Some(input) }.encode_to_vec();
    let output = LinkOutput::decode(&link.step(&input)[..]).unwrap();
    output.output.expect("every step has an answer")
}

fn with_workers(count: u32) -> Link {
    let mut link = Link::new();
    for number in 1..=count {
        assert_eq!(
            step(&mut link, Input::Open(b"hello".to_vec())),
            Output::Opened(number)
        );
    }
    assert_eq!(drain(&mut link).len(), count as usize);
    link
}

fn send(link: &mut Link, worker: u32, size: usize) -> Output {
    let frame = vec![worker as u8; size];
    step(link, Input::Send(Carried { worker, frame }))
}

/// Everything that can leave now: the packet, and the worker whose frame it completes.
fn drain(link: &mut Link) -> Vec<(Packet, u32)> {
    let mut messages = vec![];
    while let Output::Message(message) = step(link, Input::Next(Next {})) {
        messages.push((Packet::decode(&message.data[..]).unwrap(), message.sent));
    }
    messages
}

fn receive(link: &mut Link, worker: u32, kind: Kind) -> Output {
    let packet = Packet {
        worker,
        kind: Some(kind),
    };
    step(link, Input::Received(packet.encode_to_vec()))
}

fn data(size: usize, more: bool) -> Kind {
    let piece = vec![0; size];
    Kind::Data(Data { piece, more })
}

fn is_quiet(output: Output) -> bool {
    matches!(output, Output::Quiet(_))
}

#[test]
fn a_long_frame_and_short_ones_take_turns() {
    let mut link = with_workers(3);
    send(&mut link, 1, 2 * PIECE + 10);
    send(&mut link, 2, 5);
    send(&mut link, 3, 5);
    send(&mut link, 3, 6);
    let mut seen = vec![];
    for (packet, sent) in drain(&mut link) {
        let Some(Kind::Data(data)) = packet.kind else {
            panic!("expected data")
        };
        assert_eq!(sent, if data.more { 0 } else { packet.worker });
        seen.push((packet.worker, data.piece.len()));
    }
    // The turn goes on after worker 3, which was the last to say hello.
    assert_eq!(
        seen,
        [(1, PIECE), (2, 5), (3, 5), (1, PIECE), (3, 6), (1, 10)]
    );
}

#[test]
fn credit_stops_a_worker_between_frames_and_no_other_worker() {
    let mut link = with_workers(2);
    // One frame costs more than there is. It goes out whole, and the next one waits.
    send(&mut link, 1, 2 * WINDOW);
    send(&mut link, 1, 1);
    assert_eq!(drain(&mut link).len(), 2 * WINDOW / PIECE);
    send(&mut link, 2, 1);
    assert_eq!(drain(&mut link).len(), 1);
    // The debt has to be paid first.
    let debt = WINDOW + 64 * (2 * WINDOW / PIECE);
    assert!(is_quiet(receive(&mut link, 1, Kind::Credit(debt as u32))));
    assert!(drain(&mut link).is_empty());
    receive(&mut link, 1, Kind::Credit(1));
    assert_eq!(drain(&mut link)[0].1, 1);
}

#[test]
fn an_end_follows_what_the_worker_said_and_the_runtime_has_the_last_word() {
    let mut link = with_workers(1);
    send(&mut link, 1, PIECE + 1);
    assert!(is_quiet(step(&mut link, Input::End(1))));
    // What comes after the end goes nowhere, in either direction.
    assert!(is_quiet(send(&mut link, 1, 1)));
    assert!(is_quiet(receive(&mut link, 1, data(1, false))));
    let last: Vec<_> = drain(&mut link)
        .into_iter()
        .map(|(packet, _)| packet.kind.unwrap())
        .collect();
    assert!(matches!(
        last[..],
        [Kind::Data(_), Kind::Data(_), Kind::End(_)]
    ));
    let end = Ended {
        cause: Cause::Left as i32,
        reason: "goodbye".into(),
    };
    let Output::Over(over) = receive(&mut link, 1, Kind::End(end)) else {
        panic!("expected the end")
    };
    assert_eq!(
        (over.worker, over.cause, &over.reason[..]),
        (1, Cause::Left as i32, "goodbye")
    );
    // The host can hear of that later. The number never comes back.
    assert!(is_quiet(send(&mut link, 1, 1)));
    assert_eq!(step(&mut link, Input::Open(vec![])), Output::Opened(2));
}

#[test]
fn a_frame_that_is_too_long_ends_only_its_worker() {
    let mut link = with_workers(2);
    assert_eq!(send(&mut link, 1, MAX_FRAME + 1), Output::Failed(1));
    for _ in 0..MAX_FRAME / PIECE {
        assert!(is_quiet(receive(&mut link, 1, data(PIECE, true))));
    }
    assert_eq!(receive(&mut link, 1, data(1, true)), Output::Failed(1));
    assert!(is_quiet(receive(&mut link, 1, data(PIECE, true))));
    assert!(matches!(
        drain(&mut link)[..],
        [(
            Packet {
                worker: 1,
                kind: Some(Kind::End(_))
            },
            _
        )]
    ));
    let Output::Frame(frame) = receive(&mut link, 2, data(3, false)) else {
        panic!("expected a frame")
    };
    assert_eq!((frame.worker, frame.frame.len()), (2, 3));
}

#[test]
fn a_packet_or_an_input_without_a_meaning_breaks_the_link_for_good() {
    let end = || Kind::End(Ended::default());
    let breaks: [&dyn Fn(&mut Link) -> Output; 7] = [
        &|link| step(link, Input::Received(vec![0xff])),
        &|link| step(link, Input::Received(vec![])),
        &|link| receive(link, 2, data(1, false)),
        &|link| receive(link, 0, end()),
        &|link| receive(link, 1, Kind::Open(vec![])),
        &|link| send(link, 2, 1),
        &|link| step(link, Input::Open(vec![0; PIECE + 1])),
    ];
    for (i, act) in breaks.iter().enumerate() {
        let mut link = with_workers(1);
        let Output::Broken(why) = act(&mut link) else {
            panic!("case {i} goes on")
        };
        assert_eq!(step(&mut link, Input::Next(Next {})), Output::Broken(why));
    }
    let mut link = with_workers(1);
    receive(&mut link, 1, end());
    assert!(matches!(receive(&mut link, 1, end()), Output::Broken(_)));
    for input in [&b""[..], b"\xff"] {
        let output = LinkOutput::decode(&Link::new().step(input)[..]).unwrap();
        assert!(matches!(output.output, Some(Output::Broken(_))));
    }
}

#[test]
fn a_process_has_at_most_1024_workers_at_a_time() {
    let mut link = with_workers(1024);
    receive(&mut link, 7, Kind::End(Ended::default()));
    assert_eq!(step(&mut link, Input::Open(vec![])), Output::Opened(1025));
    assert!(matches!(
        step(&mut link, Input::Open(vec![])),
        Output::Broken(_)
    ));
}
