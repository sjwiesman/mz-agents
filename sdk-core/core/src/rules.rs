//! Check the rules of one request against its application and give them one spelling.
//!
//! A host sends an amount as it was written, so `used + used - left` can have three terms. The
//! normalized amount has one term for each value:
//!
//! - Multiples of the same value add up. A value whose multiples cancel out disappears.
//! - A value takes the place of its last mention, as in the amounts of the Python SDK. So `a + b + a`
//!   becomes `b + 2a`.
//! - An absent amount is zero.
//!
//! Rules and their otherwise changes keep their order. Bounds apply to the normalized amounts, but
//! every name has to be known, even in a term that cancels out. The runtime makes the same checks in
//! `mz_workflows_contracts.rules`. What a rule means for a call, a decision or an allocation is up to
//! its policy compiler.

use alloc::{
    collections::BTreeMap,
    format,
    string::{String, ToString},
    vec::Vec,
};

use prost::Message;

use crate::{
    proto::mz_workflows_contracts::{
        self as pb, add::To, check::Failure, pool::Supply, rule::Rule as Kind, term::Value,
    },
    validation,
};

const MAX_RULES: usize = 1_000;
const MAX_TERMS: usize = 100;
/// The engine multiplies and adds in 64 bits.
const MAX_NUMBER: u64 = crate::application::MAX_NUMBER as u64;
/// How many times one amount can count the same balance.
const MAX_COUNTED: u64 = 1_000;
/// The engine's own events.
const RESERVED: [&str; 3] = ["held", "grant", "refuse"];

type Result<T = ()> = core::result::Result<T, String>;

/// Normalize serialized `Rules` for a serialized `Application`, which must be a built artifact.
pub fn normalize_rules(application: &[u8], rules: &[u8]) -> Result<Vec<u8>> {
    let app: pb::Application = decode("application", application)?;
    validation::validate(&app)?;
    let mut rules: pb::Rules = decode("rules", rules)?;
    normalize(&app, &mut rules)?;
    Ok(rules.encode_to_vec())
}

/// Normalize rules in place. The application must be valid, because lookups rely on sorted names.
/// After an error the rules can be partly normalized, so do not use them.
pub(crate) fn normalize(app: &pb::Application, rules: &mut pb::Rules) -> Result {
    let penalties = rules.rules.iter().map(|rule| match &rule.rule {
        Some(Kind::Check(check)) => check.otherwise.len(),
        Some(Kind::Take(take)) => take.otherwise.len(),
        _ => 0,
    });
    if rules.rules.len() + penalties.sum::<usize>() > MAX_RULES {
        return Err(format!(
            "a request has at most {MAX_RULES} rules, counting each otherwise"
        ));
    }
    for (i, rule) in rules.rules.iter_mut().enumerate() {
        normalize_rule(app, rule).map_err(|error| format!("rule {i}: {error}"))?;
    }
    Ok(())
}

/// Decoding drops unknown fields, which could change what a message means.
fn decode<M: Message + Default>(what: &str, raw: &[u8]) -> Result<M> {
    let message = M::decode(raw).map_err(|_| format!("invalid {what}"))?;
    if message.encode_to_vec() != raw {
        return Err(format!("{what}: unknown fields or a noncanonical encoding"));
    }
    Ok(message)
}

fn require(ok: bool, error: &str) -> Result {
    if ok { Ok(()) } else { Err(error.to_string()) }
}

fn normalize_rule(app: &pb::Application, rule: &mut pb::Rule) -> Result {
    match &mut rule.rule {
        Some(Kind::Check(check)) => {
            normalize_amount(app, &mut check.amount)?;
            let waits = match Failure::try_from(check.on_failure) {
                Ok(Failure::Wait) => true,
                Ok(Failure::Refuse) => false,
                _ => return Err("a check waits or refuses".to_string()),
            };
            require(
                !waits || check.otherwise.is_empty(),
                "a check that waits never fails",
            )?;
            normalize_otherwise(app, &mut check.otherwise)
        }
        Some(Kind::Take(take)) => {
            check_key(&take.key)?;
            let units = normalize_units(app, find_pool(app, &take.pool)?, &mut take.units)?;
            require(
                !take.estimate || units.terms.is_empty(),
                "an estimate is a plain number",
            )?;
            normalize_otherwise(app, &mut take.otherwise)
        }
        Some(Kind::Add(add)) => normalize_add(app, add),
        None => Err("expected a check, a take or an add".to_string()),
    }
}

fn normalize_otherwise(app: &pb::Application, moves: &mut [pb::Add]) -> Result {
    moves.iter_mut().try_for_each(|add| {
        normalize_add(app, add)?;
        require(add.when.is_empty(), "otherwise already names the outcome")
    })
}

fn normalize_add(app: &pb::Application, add: &mut pb::Add) -> Result {
    check_key(&add.key)?;
    match &add.to {
        Some(To::Pool(name)) => {
            let pool = find_pool(app, name)?;
            normalize_units(app, pool, &mut add.units)?;
            require(
                pool.window_ms == 0,
                "a pool with a window gets its units back on its own",
            )?;
            require(add.when.is_empty(), "only a counter depends on the outcome")
        }
        Some(To::Counter(name)) => {
            check_counter(app, name)?;
            let units = normalize_amount(app, &mut add.units)?;
            require(units.terms.is_empty(), "a counter adds a plain number")?;
            require(
                !RESERVED.contains(&add.when.as_str()),
                "when names an outcome such as failed",
            )
        }
        None => Err("add needs a pool or a counter".to_string()),
    }
}

/// Normalize what a take or an add moves. Only the runtime can tell whether a live amount is negative.
fn normalize_units<'a>(
    app: &pb::Application,
    pool: &pb::Pool,
    units: &'a mut Option<pb::Amount>,
) -> Result<&'a pb::Amount> {
    let units = normalize_amount(app, units)?;
    let mut values = units.terms.iter().map(|term| &term.value);
    require(
        values.all(|value| matches!(value, Some(Value::Live(_)))),
        "a change cannot depend on a balance",
    )?;
    require(
        !units.terms.is_empty() || units.constant >= 0,
        "take or add a positive number of units",
    )?;
    let priced = matches!(&pool.supply, Some(Supply::Live(live)) if !live.price_field.is_empty());
    require(
        !priced || units.terms.is_empty(),
        "a priced pool counts whole units",
    )?;
    Ok(units)
}

fn normalize_amount<'a>(
    app: &pb::Application,
    amount: &'a mut Option<pb::Amount>,
) -> Result<&'a pb::Amount> {
    let amount = amount.get_or_insert_default();
    require(
        amount.constant.unsigned_abs() <= MAX_NUMBER,
        "a number is at most 10**15",
    )?;

    // The last mention and the sum of each value. The sum of any list of 64-bit numbers fits.
    let mut sums = BTreeMap::new();
    for (at, term) in amount.terms.iter().enumerate() {
        let value = check_value(app, term.value.as_ref())?;
        if term.times != 0 {
            let (last, sum) = sums.entry(value).or_insert((at, 0_i128));
            *last = at;
            *sum += i128::from(term.times);
        }
    }
    let mut kept = BTreeMap::new();
    for ((kind, ..), (last, sum)) in sums {
        let limit = if kind == LIVE {
            MAX_NUMBER
        } else {
            MAX_COUNTED
        };
        let times = i64::try_from(sum)
            .ok()
            .filter(|times| times.unsigned_abs() <= limit)
            .ok_or("a term counts too often")?;
        if times != 0 {
            kept.insert(last, times);
        }
    }
    if kept.len() > MAX_TERMS {
        return Err(format!("an amount has at most {MAX_TERMS} terms"));
    }

    let mut at = 0;
    amount.terms.retain_mut(|term| {
        let times = kept.get(&at);
        at += 1;
        term.times = times.copied().unwrap_or(0);
        times.is_some()
    });
    Ok(amount)
}

const LIVE: u8 = 0;

/// Check the names of a value and return what tells it from others: its kind, name, key and field.
fn check_value<'a>(
    app: &pb::Application,
    value: Option<&'a Value>,
) -> Result<(u8, &'a str, &'a str, &'a str)> {
    let (kind, balance) = match value.ok_or("a term needs a value")? {
        Value::Live(live) => {
            let view = find(&app.views, &live.view, |view| &view.name);
            if !view.is_some_and(|view| view.live_fields.contains(&live.field)) {
                return Err(format!("unknown live field: {}.{}", live.view, live.field));
            }
            check_key(&live.key)?;
            return Ok((
                LIVE,
                live.view.as_str(),
                live.key.as_str(),
                live.field.as_str(),
            ));
        }
        Value::Used(balance) => (1, balance),
        Value::Left(balance) => (2, balance),
        Value::Count(balance) => (3, balance),
    };
    if matches!(value, Some(Value::Count(_))) {
        check_counter(app, &balance.name)?;
    } else {
        find_pool(app, &balance.name)?;
    }
    check_key(&balance.key)?;
    Ok((kind, balance.name.as_str(), balance.key.as_str(), ""))
}

fn check_key(key: &str) -> Result {
    require(!key.is_empty(), "a key cannot be empty")
}

fn find_pool<'a>(app: &'a pb::Application, name: &str) -> Result<&'a pb::Pool> {
    find(&app.pools, name, |pool| &pool.name).ok_or_else(|| format!("unknown pool: {name}"))
}

fn check_counter(app: &pb::Application, name: &str) -> Result {
    match find(&app.counters, name, |counter| &counter.name) {
        Some(_) => Ok(()),
        None => Err(format!("unknown counter: {name}")),
    }
}

/// The declarations of a valid application are sorted by name.
fn find<'a, T>(items: &'a [T], name: &str, name_of: fn(&T) -> &String) -> Option<&'a T> {
    let at = items.binary_search_by(|item| name_of(item).as_str().cmp(name));
    at.ok().map(|at| &items[at])
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    const MAX: i64 = MAX_NUMBER as i64;

    fn vectors() -> serde_json::Value {
        serde_json::from_str(include_str!("../../../tests/contracts/vectors.json")).unwrap()
    }

    fn unhex(hex: &serde_json::Value) -> Vec<u8> {
        let hex = hex.as_str().unwrap();
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
            .collect()
    }

    /// The valid application that the Python contract tests use.
    fn application() -> Vec<u8> {
        unhex(&vectors()["application"]["bytes"])
    }

    fn balance(name: &str, key: &str) -> pb::Balance {
        pb::Balance {
            name: name.into(),
            key: key.into(),
        }
    }

    fn used(key: &str) -> Value {
        Value::Used(balance("stock", key))
    }

    fn left(key: &str) -> Value {
        Value::Left(balance("stock", key))
    }

    fn count(key: &str) -> Value {
        Value::Count(balance("bought", key))
    }

    fn price(key: &str) -> Value {
        Value::Live(pb::LiveField {
            view: "app.limits".into(),
            key: key.into(),
            field: "price".into(),
        })
    }

    fn amount(constant: i64, terms: Vec<(i64, Value)>) -> Option<pb::Amount> {
        let terms = terms.into_iter().map(|(times, value)| pb::Term {
            times,
            value: Some(value),
        });
        Some(pb::Amount {
            constant,
            terms: terms.collect(),
        })
    }

    fn check(amount: Option<pb::Amount>) -> pb::Check {
        pb::Check {
            amount,
            on_failure: Failure::Refuse.into(),
            otherwise: vec![],
        }
    }

    fn take(pool: &str, units: Option<pb::Amount>) -> pb::Take {
        pb::Take {
            pool: pool.into(),
            key: "a".into(),
            units,
            ..Default::default()
        }
    }

    fn add(to: To, units: Option<pb::Amount>) -> pb::Add {
        pb::Add {
            to: Some(to),
            key: "a".into(),
            units,
            when: String::new(),
        }
    }

    fn pool(name: &str) -> To {
        To::Pool(name.into())
    }

    fn bought() -> pb::Add {
        add(To::Counter("bought".into()), amount(1, vec![]))
    }

    fn rules(kinds: Vec<Kind>) -> pb::Rules {
        let rules = kinds.into_iter().map(|kind| pb::Rule { rule: Some(kind) });
        pb::Rules {
            rules: rules.collect(),
        }
    }

    fn run(rules: &pb::Rules) -> Result<pb::Rules> {
        let raw = normalize_rules(&application(), &rules.encode_to_vec())?;
        assert_eq!(
            normalize_rules(&application(), &raw).unwrap(),
            raw,
            "a second pass changes nothing"
        );
        Ok(pb::Rules::decode(raw.as_slice()).unwrap())
    }

    #[track_caller]
    fn sums_to(before: Option<pb::Amount>, after: Option<pb::Amount>) {
        let found = run(&rules(vec![Kind::Check(check(before))])).unwrap();
        assert_eq!(found, rules(vec![Kind::Check(check(after))]));
    }

    #[track_caller]
    fn rejects(kind: Kind, expected: &str) {
        let error = run(&rules(vec![kind])).unwrap_err();
        assert!(error.starts_with("rule 0: "), "{error:?}");
        assert!(error.contains(expected), "{error:?} lacks {expected:?}");
    }

    #[test]
    fn keeps_the_encodings_of_the_python_contract() {
        let vectors = vectors();
        for (name, hex) in vectors["rules"].as_object().unwrap() {
            let raw = unhex(hex);
            assert_eq!(
                normalize_rules(&application(), &raw).unwrap(),
                raw,
                "{name}"
            );
        }
    }

    #[test]
    fn a_value_moves_to_its_last_mention() {
        sums_to(
            amount(7, vec![(1, used("a")), (3, left("a")), (2, used("a"))]),
            amount(7, vec![(3, left("a")), (3, used("a"))]),
        );
        // A multiple of zero is no mention.
        sums_to(
            amount(0, vec![(1, used("a")), (3, left("a")), (0, used("a"))]),
            amount(0, vec![(1, used("a")), (3, left("a"))]),
        );
        // The kind and the key are part of a value.
        let distinct = vec![
            (1, used("b")),
            (1, used("a")),
            (1, left("a")),
            (1, price("a")),
            (1, count("a")),
        ];
        sums_to(amount(0, distinct.clone()), amount(0, distinct));
    }

    #[test]
    fn canceled_terms_disappear() {
        sums_to(
            amount(1, vec![(2, used("a")), (1, count("a")), (-2, used("a"))]),
            amount(1, vec![(1, count("a"))]),
        );
        sums_to(None, amount(0, vec![]));
        // The rest is a plain number, which an estimate needs.
        let estimate = |units| {
            Kind::Take(pb::Take {
                estimate: true,
                ..take("tokens", units)
            })
        };
        let canceled = amount(5, vec![(1, price("a")), (-1, price("a"))]);
        assert_eq!(
            run(&rules(vec![estimate(canceled)])).unwrap(),
            rules(vec![estimate(amount(5, vec![]))])
        );
    }

    #[test]
    fn bounds_apply_to_the_sums() {
        // Only the final sum is in range. An earlier one does not fit in 64 bits.
        sums_to(
            amount(
                -MAX,
                vec![
                    (i64::MAX, price("a")),
                    (i64::MAX, price("a")),
                    (-i64::MAX, price("a")),
                    (MAX - i64::MAX, price("a")),
                ],
            ),
            amount(-MAX, vec![(MAX, price("a"))]),
        );
        sums_to(
            amount(0, vec![(600, used("a")), (400, used("a"))]),
            amount(0, vec![(1_000, used("a"))]),
        );
        for constant in [MAX + 1, -MAX - 1, i64::MIN] {
            rejects(Kind::Check(check(amount(constant, vec![]))), "10**15");
        }
        for terms in [
            vec![(MAX, price("a")), (1, price("a"))],
            vec![(i64::MIN, price("a")), (i64::MIN, price("a"))],
            vec![(600, used("a")), (401, used("a"))],
            vec![(-1_001, count("a"))],
        ] {
            rejects(Kind::Check(check(amount(0, terms))), "too often");
        }
    }

    #[test]
    fn an_amount_has_a_hundred_values() {
        let terms = |values: usize| (0..300).map(move |i| (1, used(&format!("{}", i % values))));
        let found = run(&rules(vec![Kind::Check(check(amount(
            0,
            terms(100).collect(),
        )))]));
        let Some(Kind::Check(found)) = found.unwrap().rules.remove(0).rule else {
            panic!("a check stays a check");
        };
        let found = found.amount.unwrap().terms;
        assert_eq!(found.len(), 100);
        assert!(found.iter().all(|term| term.times == 3));
        rejects(
            Kind::Check(check(amount(0, terms(101).collect()))),
            "at most 100 terms",
        );
    }

    #[test]
    fn rules_and_otherwise_keep_their_order() {
        let ordered = rules(vec![
            Kind::Add(bought()),
            Kind::Take(pb::Take {
                otherwise: vec![bought(), add(pool("credit"), amount(2, vec![])), bought()],
                ..take("stock", amount(3, vec![]))
            }),
            Kind::Check(check(amount(1, vec![]))),
            Kind::Add(bought()),
        ]);
        assert_eq!(run(&ordered).unwrap(), ordered);
    }

    #[test]
    fn an_otherwise_counts_as_a_rule() {
        let penalized = |otherwise: usize| {
            rules(vec![
                Kind::Add(bought()),
                Kind::Check(pb::Check {
                    otherwise: vec![bought(); otherwise],
                    ..check(None)
                }),
            ])
        };
        run(&penalized(998)).unwrap();
        let error = run(&penalized(999)).unwrap_err();
        assert!(error.contains("counting each otherwise"), "{error:?}");
    }

    #[test]
    fn names_are_known_even_if_their_terms_cancel() {
        for (value, expected) in [
            (Value::Used(balance("bought", "a")), "unknown pool: bought"),
            (Value::Left(balance("other", "a")), "unknown pool: other"),
            (
                Value::Count(balance("stock", "a")),
                "unknown counter: stock",
            ),
            (used(""), "key cannot be empty"),
            (price(""), "key cannot be empty"),
            (
                Value::Live(pb::LiveField {
                    view: "app.orders".into(),
                    key: "a".into(),
                    field: "units".into(),
                }),
                "unknown live field: app.orders.units",
            ),
        ] {
            let terms = vec![(1, value.clone()), (-1, value)];
            rejects(Kind::Check(check(amount(0, terms))), expected);
        }
        let mut nothing = check(amount(0, vec![(1, used("a"))]));
        nothing.amount.as_mut().unwrap().terms[0].value = None;
        rejects(Kind::Check(nothing), "a term needs a value");
    }

    #[test]
    fn checks_wait_or_refuse() {
        for on_failure in [0, 3] {
            let unclear = pb::Check {
                on_failure,
                ..check(None)
            };
            rejects(Kind::Check(unclear), "waits or refuses");
        }
        let waits = pb::Check {
            on_failure: Failure::Wait.into(),
            otherwise: vec![bought()],
            ..check(None)
        };
        rejects(Kind::Check(waits), "never fails");
    }

    #[test]
    fn takes_match_their_pool() {
        let one = || amount(1, vec![]);
        let live = || amount(0, vec![(1, price("a"))]);
        rejects(Kind::Take(take("bought", one())), "unknown pool: bought");
        rejects(
            Kind::Take(take("stock", amount(-1, vec![]))),
            "positive number",
        );
        rejects(
            Kind::Take(take("stock", amount(0, vec![(1, count("a"))]))),
            "depend on a balance",
        );
        rejects(Kind::Take(take("room", live())), "whole units");
        let keyless = pb::Take {
            key: String::new(),
            ..take("stock", one())
        };
        rejects(Kind::Take(keyless), "key cannot be empty");
        let estimate = pb::Take {
            estimate: true,
            ..take("credit", live())
        };
        rejects(Kind::Take(estimate), "an estimate is a plain number");
        let late = pb::Take {
            otherwise: vec![pb::Add {
                when: "failed".into(),
                ..bought()
            }],
            ..take("credit", one())
        };
        rejects(Kind::Take(late), "already names the outcome");
    }

    #[test]
    fn adds_match_their_target() {
        let one = || amount(1, vec![]);
        let when = |outcome: &str, add: pb::Add| {
            Kind::Add(pb::Add {
                when: outcome.into(),
                ..add
            })
        };
        run(&rules(vec![when("failed", bought())])).unwrap();
        // A correction can lower a count.
        let lower = add(To::Counter("bought".into()), amount(-1, vec![]));
        run(&rules(vec![Kind::Add(lower)])).unwrap();
        for event in RESERVED {
            rejects(when(event, bought()), "outcome such as failed");
        }
        rejects(
            when("done", add(pool("credit"), one())),
            "only a counter depends",
        );
        rejects(Kind::Add(add(pool("tokens"), one())), "back on its own");
        rejects(
            Kind::Add(add(To::Counter("stock".into()), one())),
            "unknown counter: stock",
        );
        let live = amount(0, vec![(1, price("a"))]);
        rejects(
            Kind::Add(add(To::Counter("bought".into()), live)),
            "adds a plain number",
        );
        let nowhere = pb::Add {
            to: None,
            ..bought()
        };
        rejects(Kind::Add(nowhere), "needs a pool or a counter");
    }

    #[test]
    fn an_error_names_its_rule() {
        let mut broken = rules(vec![Kind::Add(bought())]);
        broken.rules.push(pb::Rule { rule: None });
        assert_eq!(
            run(&broken).unwrap_err(),
            "rule 1: expected a check, a take or an add"
        );
    }

    #[test]
    fn inputs_have_a_canonical_encoding() {
        let app = application();
        assert!(normalize_rules(&app, &[]).unwrap().is_empty());
        // Field 15 is unknown, and a lone tag is not a message.
        let unknown = [0x78, 1];
        let error = normalize_rules(&app, &unknown).unwrap_err();
        assert!(error.starts_with("rules: unknown fields"), "{error:?}");
        assert_eq!(normalize_rules(&app, &[0x0a]).unwrap_err(), "invalid rules");
        let newer = [app.as_slice(), &unknown].concat();
        let error = normalize_rules(&newer, &[]).unwrap_err();
        assert!(
            error.starts_with("application: unknown fields"),
            "{error:?}"
        );
        assert!(normalize_rules(&[], &[]).unwrap_err().contains("version"));
    }
}
