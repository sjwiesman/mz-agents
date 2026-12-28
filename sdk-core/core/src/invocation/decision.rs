//! End a decision with its proposal.
//!
//! The proposal is checked first, so a rejected one leaves the callback in control. If the decision
//! has rules, its policy then runs on the row as Materialize wrote it, and its rules end the job:
//!
//! ```text
//! decide(1, "paid")                       Idle, with the last batch and the finish
//! decide(1, "paid", otherwise "late")     RunPolicy(2, decision)
//! policy_result(2, rules)                 Idle, with the last batch and the finish
//! ```
//!
//! The runtime makes the same checks in `mz_workflows_contracts.decision` and its `evidence` module.

use serde_json::Value;

use super::{Invocation, effects::Then};
use crate::application::{Application, MAX_NUMBER};
use crate::proto::mz_workflows::host::{Decide, Review, output::Transfer};
use crate::proto::mz_workflows_contracts::protocol::{Final, Until, end::Outcome};
use crate::proto::mz_workflows_contracts::{Decision, Function, function::Kind};
use crate::{Error, invalid, protocol_error, unexpected, validation, values};

/// The label that the engine selects when a review times out.
const EXPIRED: &str = "expired";

impl Invocation {
    pub fn decide(&mut self, app: &Application, decide: Decide) -> Result<Transfer, Error> {
        let asked = &self.running(decide.token)?.asked;
        let function = &asked.function;
        let Some(Kind::Decision(decision)) = &function.kind else {
            return Err(unexpected("only a decision ends with a proposal"));
        };
        let has_rules = decision.rules.is_some();
        if decide.otherwise.is_some() != has_rules {
            return Err(invalid(
                "a proposal has an otherwise exactly when the decision has rules",
            ));
        }
        if decide.deadline_ms.is_some() && !has_rules {
            return Err(invalid("a deadline needs rules to wait for"));
        }
        if let Some(review) = &decide.pending
            && !allows_review(app, function, decision, review)
        {
            return Err(invalid("the decision cannot wait for this review"));
        }
        let result = check_result(function, &decide.result)?;
        let reviews = decide.pending.iter();
        let released = reviews.flat_map(|review| review.release.values());
        for other in decide.otherwise.iter().chain(released) {
            check_result(function, other)?;
        }
        if let Some(page) = &decision.page {
            let items = count_items(&asked.args, &page.items)?;
            if result.as_array().map(|results| results.len()) != Some(items) {
                return Err(invalid("a page needs one result for each item"));
            }
        }

        let (name, row) = (function.name.clone(), asked.args.clone());
        let proposal = Final {
            result: decide.result,
            otherwise: decide.otherwise,
            pending: decide.pending.map(|review| Until {
                source: review.source,
                accept: review.accept,
                release: review.release,
                timeout_ms: review.timeout_ms,
            }),
            // Every time in the past means the same, and the wire has only positive times.
            deadline_ms: decide.deadline_ms.map(|deadline| deadline.max(1)),
            rules: None,
        };
        if has_rules {
            return Ok(self.run_policy(name, row, Then::Decide(proposal)));
        }
        self.end(Outcome::Final(proposal))
    }
}

/// Only a single result can wait, and only for a declared view with a text outcome. A review that can
/// time out needs a result to release for that.
fn allows_review(
    app: &Application,
    function: &Function,
    decision: &Decision,
    review: &Review,
) -> bool {
    let mut labels = review.release.keys();
    decision.page.is_none()
        && function.views.contains(&review.source)
        && app
            .view(&review.source)
            .is_some_and(|view| validation::has_text_field(view, "outcome"))
        && valid_label(&review.accept)
        && labels.all(|label| valid_label(label) && *label != review.accept)
        && review.timeout_ms.is_none_or(|timeout| {
            (1..=MAX_NUMBER).contains(&timeout) && review.release.contains_key(EXPIRED)
        })
}

/// The runtime strips labels in Python, where U+001C to U+001F are also spaces.
fn valid_label(label: &str) -> bool {
    let is_space = |c: char| c.is_whitespace() || matches!(c, '\u{1c}'..='\u{1f}');
    !label.contains('\0') && !label.chars().all(is_space)
}

fn check_result(function: &Function, text: &str) -> Result<Value, Error> {
    let schema = function.result.as_ref();
    schema
        .and_then(|schema| values::decode(schema, text).ok())
        .ok_or_else(|| invalid("a result does not have the declared type"))
}

/// The number of items on a page. The row comes from the runtime, so the host cannot correct it.
fn count_items(row: &str, field: &str) -> Result<usize, Error> {
    let row: Option<Value> = serde_json::from_str(row).ok();
    row.as_ref()
        .and_then(|row| row.get(field)?.as_array())
        .map(|items| items.len())
        .ok_or_else(|| protocol_error("the row of a page has no list of items"))
}
