//! The baseline of sdk-core/bench: the jobs that the bindings run, with no language boundary.
//!
//!     replay <fixture-directory> <warmup-jobs> <measured-jobs>
//!
//! It encodes and decodes the host messages as every host does, so the difference to a binding is the
//! boundary and the host language. sdk-core/bench/README.md describes the fixture and the report.

use std::{env, fs, hint::black_box, path::PathBuf, time::Instant};

use mz_sdk_core::Session;
use prost::Message as _;

#[allow(dead_code, clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_includes.rs"));
}

use proto::mz_workflows::host::{Complete, Input, Output, Run, input::Operation, output::Transfer};

struct Host {
    session: Session,
    args: String,
    result: String,
    bytes_in: usize,
    bytes_out: usize,
}

impl Host {
    fn step(&mut self, operation: Option<Operation>) -> Output {
        let input = Input {
            operation,
            call_budget: None,
        }
        .encode_to_vec();
        let output = self.session.step(&input);
        self.bytes_in += input.len();
        self.bytes_out += output.len();
        Output::decode(output.as_slice()).unwrap()
    }

    /// The callback. It checks its arguments and returns the prepared result.
    fn echo(&self, run: &Run) -> String {
        assert_eq!((run.r#fn.as_str(), &run.args), ("echo", &self.args));
        self.result.clone()
    }

    fn job(&mut self, invoke: &[u8]) -> Output {
        let output = self.step(Some(Operation::Frame(invoke.to_vec())));
        let Some(Transfer::Run(run)) = output.transfer else {
            panic!("expected a callback, got {:?}", output.transfer);
        };
        let result = self.echo(&run);
        self.step(Some(Operation::Complete(Complete {
            token: run.token,
            result,
        })))
    }
}

fn main() {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let [fixture, warmup, jobs] = arguments.as_slice() else {
        panic!("usage: replay <fixture-directory> <warmup-jobs> <measured-jobs>");
    };
    let read = |name: &str| fs::read(PathBuf::from(fixture).join(name)).unwrap();
    let text = |name: &str| String::from_utf8(read(name)).unwrap();
    let (warmup, jobs): (usize, usize) = (warmup.parse().unwrap(), jobs.parse().unwrap());
    let (artifact, invoke) = (read("artifact"), read("invoke"));
    let expected = [read("batch"), read("finish")];

    let start = Instant::now();
    let (session, _) = Session::open(&artifact);
    let open_ns = start.elapsed().as_nanos();
    let mut host = Host {
        session: session.expect("the core accepts the artifact"),
        args: text("args"),
        result: text("result"),
        bytes_in: 0,
        bytes_out: 0,
    };

    let mut samples = Vec::with_capacity(warmup + jobs);
    let mut first = (0, 0);
    for index in 0..warmup + jobs {
        let start = Instant::now();
        let output = host.job(&invoke);
        samples.push(start.elapsed().as_nanos());
        assert!(matches!(output.transfer, Some(Transfer::Idle(_))));
        assert_eq!(output.frames, expected);
        if index == 0 {
            first = (host.bytes_in, host.bytes_out);
        }
    }

    // The number of these does not depend on `jobs`, so bench.py can subtract their CPU time.
    let mut crossing_ns = 0;
    for _ in 0..2 {
        let start = Instant::now();
        for _ in 0..warmup {
            let output = black_box(host.step(None));
            assert!(matches!(output.transfer, Some(Transfer::Rejected(_))));
        }
        crossing_ns = start.elapsed().as_nanos() / warmup as u128;
    }

    let samples: Vec<String> = samples.iter().map(u128::to_string).collect();
    println!(
        r#"{{"open_ns":{open_ns},"crossing_ns":{crossing_ns},"bytes_in":{},"bytes_out":{},"samples":[{}]}}"#,
        first.0,
        first.1,
        samples.join(",")
    );
}
