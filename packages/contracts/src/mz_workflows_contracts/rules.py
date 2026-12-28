"""Check the rules of one request against the application that declares their pools and views.

What a rule means for a call, a decision or an allocation is up to the policy compiler. Only an
allocation can take from a sampled pool, for example.
"""

from mz_workflows_contracts import application_pb2, rules_pb2 as pb
from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.values import ContractError

MAX_RULES = 1_000
MAX_TERMS = 100
# How many times one amount can count the same balance.
MAX_COUNTED = 1_000
# The engine's own events.
RESERVED = ("held", "grant", "refuse")


def check_rules(rules: pb.Rules, app: application_pb2.Application | Names):
    """Check bounds, names and shapes. The application is already checked. Pass its Names to reuse them."""
    penalties = sum(len(rule.check.otherwise) + len(rule.take.otherwise) for rule in rules.rules)
    if len(rules.rules) + penalties > MAX_RULES:
        raise ContractError(f"a request has at most {MAX_RULES} rules, counting each otherwise")
    names = app if isinstance(app, Names) else Names.of(app)
    for i, rule in enumerate(rules.rules):
        try:
            _rule(rule, names)
        except ContractError as exc:
            raise ContractError(f"rule {i}: {exc}") from exc


def _rule(rule: pb.Rule, names: Names):
    match rule.WhichOneof("rule"):
        case "check":
            _amount(rule.check.amount, names)
            if rule.check.on_failure not in (pb.Check.WAIT, pb.Check.REFUSE):
                raise ContractError("a check waits or refuses")
            if rule.check.otherwise and rule.check.on_failure == pb.Check.WAIT:
                raise ContractError("a check that waits never fails")
            _otherwise(rule.check.otherwise, names)
        case "take":
            take = rule.take
            _key(take.key)
            _units(take.units, _pool(take.pool, names), names)
            if take.estimate and take.units.terms:
                raise ContractError("an estimate is a plain number")
            _otherwise(take.otherwise, names)
        case "add":
            _add(rule.add, names)
        case _:
            raise ContractError("expected a check, a take or an add")


def _key(key: str):
    if not key:
        raise ContractError("a key cannot be empty")
    if "\0" in key:
        raise ContractError("a key cannot contain NUL")


def _pool(name: str, names: Names) -> application_pb2.Pool:
    if name not in names.pools:
        raise ContractError(f"unknown pool: {name}")
    return names.pools[name]


def _amount(amount: pb.Amount, names: Names):
    if abs(amount.constant) > MAX_NUMBER:
        raise ContractError("a number is at most 10**15")
    if len(amount.terms) > MAX_TERMS:
        raise ContractError(f"an amount has at most {MAX_TERMS} terms")
    seen = set()
    for term in amount.terms:
        kind = term.WhichOneof("value")
        match kind:
            case "live":
                view = names.views.get(term.live.view)
                if view is None or term.live.field not in view.live_fields:
                    raise ContractError(f"unknown live field: {term.live.view}.{term.live.field}")
                source = (kind, term.live.view, term.live.key, term.live.field)
            case "used" | "left" | "count":
                balance = getattr(term, kind)
                if balance.name not in (names.counters if kind == "count" else names.pools):
                    raise ContractError(f"unknown {'counter' if kind == 'count' else 'pool'}: {balance.name}")
                source = (kind, balance.name, balance.key)
            case _:
                raise ContractError("a term needs a value")
        _key(source[2])
        if source in seen:
            raise ContractError("an amount uses each value once")
        seen.add(source)
        if not 0 < abs(term.times) <= (MAX_NUMBER if kind == "live" else MAX_COUNTED):
            raise ContractError("a term counts too often or not at all")


def _units(units: pb.Amount, pool: application_pb2.Pool, names: Names):
    _amount(units, names)
    if any(term.WhichOneof("value") != "live" for term in units.terms):
        raise ContractError("a change cannot depend on a balance")
    # Only the runtime can tell whether a live amount is negative.
    if not units.terms and units.constant < 0:
        raise ContractError("take or add a positive number of units")
    if pool.live.price_field and units.terms:
        raise ContractError("a priced pool counts whole units")


def _add(add: pb.Add, names: Names):
    _key(add.key)
    match add.WhichOneof("to"):
        case "pool":
            pool = _pool(add.pool, names)
            _units(add.units, pool, names)
            if pool.window_ms:
                raise ContractError("a pool with a window gets its units back on its own")
            if add.when:
                raise ContractError("only a counter depends on the outcome")
        case "counter":
            if add.counter not in names.counters:
                raise ContractError(f"unknown counter: {add.counter}")
            _amount(add.units, names)
            if add.units.terms:
                raise ContractError("a counter adds a plain number")
            if add.when in RESERVED:
                raise ContractError("when names an outcome such as failed")
        case _:
            raise ContractError("add needs a pool or a counter")


def _otherwise(moves, names: Names):
    for move in moves:
        _add(move, names)
        if move.when:
            raise ContractError("otherwise already names the outcome")
