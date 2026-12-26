//! Order the facts of one invocation and group them into bounded batches.

use alloc::vec::Vec;
use core::mem;

use prost::Message;

use crate::Error;
use crate::proto::mz_workflows::host::closed;
use crate::proto::mz_workflows_contracts::protocol::{Batch, Fact, fact::Site};

const MAX_BATCH: usize = 64;
const MAX_BATCH_BYTES: usize = 65_536;
const MAX_FACTS: u64 = 1 << 18;

/// The ordinal of a fact is its position in the whole invocation, and the first one is 1.
#[derive(Default)]
pub struct Batches {
    pub count: u64,
    pending: Batch,
    ready: Vec<Batch>,
}

impl Batches {
    /// Stage a fact and return its ordinal, which is also the ID of a declaration.
    pub fn emit(&mut self, site: Site) -> Result<u32, Error> {
        if self.count >= MAX_FACTS {
            return Err(Error::Closed(
                closed::Code::LimitExceeded,
                "the job has too many facts",
            ));
        }
        let fact = Fact { site: Some(site) };
        // A fact above the limit gets a batch of its own.
        if self.pending.facts.len() >= MAX_BATCH
            || self.pending.encoded_len() + fact.encoded_len() > MAX_BATCH_BYTES
        {
            self.flush();
        }
        self.count += 1;
        if self.pending.facts.is_empty() {
            self.pending.first = self.count;
        }
        self.pending.facts.push(fact);
        // The limit on facts is far below 32 bits.
        Ok(self.count as u32)
    }

    /// End the batch. A fact that asks the runtime for something has to be the last one in it.
    pub fn flush(&mut self) {
        if !self.pending.facts.is_empty() {
            self.ready.push(mem::take(&mut self.pending));
        }
    }

    /// The batches to send now, in order.
    pub fn take(&mut self) -> Vec<Batch> {
        mem::take(&mut self.ready)
    }
}

#[cfg(test)]
mod tests {
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use serde::Deserialize;

    use super::*;
    use crate::proto::mz_workflows_contracts::protocol::{End, end::Outcome};

    #[derive(Deserialize)]
    struct Case {
        facts: Vec<(usize, usize)>,
        batches: Option<Vec<(u64, usize)>>,
        error: Option<String>,
    }

    fn emit(facts: &[(usize, usize)]) -> Result<Vec<(u64, usize)>, Error> {
        let mut batches = Batches::default();
        for &(count, size) in facts {
            for _ in 0..count {
                batches.emit(Site::End(End {
                    outcome: Some(Outcome::Result("x".repeat(size))),
                }))?;
            }
        }
        batches.flush();
        let ready = batches.take();
        assert!(batches.take().is_empty());
        Ok(ready
            .into_iter()
            .map(|b| (b.first, b.facts.len()))
            .collect())
    }

    #[test]
    fn shared_batch_limits() {
        let cases: BTreeMap<String, Case> =
            serde_json::from_str(include_str!("../../../tests/conformance/batches.json")).unwrap();
        for (name, case) in cases {
            match emit(&case.facts) {
                Ok(batches) => assert_eq!(case.batches, Some(batches), "{name}"),
                Err(Error::Closed(closed::Code::LimitExceeded, reason)) => {
                    assert_eq!(case.error.as_deref(), Some(reason), "{name}");
                }
                Err(_) => panic!("unexpected failure in {name}"),
            }
        }
    }
}
