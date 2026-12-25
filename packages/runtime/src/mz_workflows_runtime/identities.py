"""What a rule can read, change or multiply by. types.ddp declares the same variants.

The dataflow compares the parts of an identity and never its name. The functions below write names, which
people read, sizes.py measures and a policy sorts by. Nothing takes a name apart again.
"""

from typing import NamedTuple

from .codec import OneOf, Tagged, Variant


class Partition(NamedTuple):
    """One key of a pool."""

    pool: str
    key: str


class CounterKey(NamedTuple):
    counter: str
    key: str


class FieldKey(NamedTuple):
    """A live field in one row of a view."""

    view: str
    field: str
    key: str


class RuleFact(Variant):
    """A number that a rule reads. The unit is always 1, which makes a constant one more term in a sum."""

    UNIT, LIVE_FIELD, SAMPLED_COUNT = range(3)


class Account(Variant):
    """A running balance.

    Releasing a hold must work even if the pool it came from is used up. The release therefore has a
    balance of its own with the same limit.
    """

    POOL_USE, UNDO_USE, COUNTER_USE = range(3)


class Rate(Variant):
    """What one unit of a posting is worth. The usage arrives when the call settles."""

    PRICED_AT, REPORTED_USAGE = range(2)


RULE_FACT = OneOf(((), (str, str, str), (str, str)))
ACCOUNT = OneOf(((str, str),) * 3)


def fact_name(fact: Tagged) -> str:
    """The unit has no name."""
    match RuleFact.of(fact):
        case RuleFact.UNIT:
            return ""
        case RuleFact.LIVE_FIELD:
            view, field, key = fact.payload
            return f"{view}.{field}/{key}"
        case RuleFact.SAMPLED_COUNT:
            return "@" + "/".join(fact.payload)


def balance_name(account: Tagged) -> str:
    """The key of a pool or counter. An undo has the name of the pool that it gives back to."""
    return "/".join(account.payload)


def account_name(account: Tagged) -> str:
    """The same name, with a mark that sets the balance of an undo apart."""
    return ("release:" if Account.of(account) is Account.UNDO_USE else "") + balance_name(account)


def rate_name(rate: Tagged) -> str:
    return "@usage" if Rate.of(rate) is Rate.REPORTED_USAGE else fact_name(rate.payload)


def partition_name(partition: tuple[str, str] | None) -> str:
    """An absent partition has no name."""
    return "" if partition is None else "/".join(partition)


# Names order the rows of a policy by their UTF-8 bytes. Two identities can have one name, so the parts
# decide between those. The kinds are listed here to keep the order apart from the lanes.
type Order = tuple[bytes, int, tuple[bytes, ...]]


def _order(name: str, kind: int, parts: tuple[str, ...]) -> Order:
    return name.encode(), kind, tuple(part.encode() for part in parts)


def fact_order(fact: Tagged) -> Order:
    kinds = [RuleFact.UNIT, RuleFact.LIVE_FIELD, RuleFact.SAMPLED_COUNT]
    return _order(fact_name(fact), kinds.index(RuleFact.of(fact)), fact.payload)


def account_order(account: Tagged) -> Order:
    kinds = [Account.POOL_USE, Account.UNDO_USE, Account.COUNTER_USE]
    return _order(account_name(account), kinds.index(Account.of(account)), account.payload)


def rate_order(rate: Tagged) -> Order:
    if Rate.of(rate) is Rate.REPORTED_USAGE:
        return _order(rate_name(rate), -1, ())
    return fact_order(rate.payload)


def partition_order(partition: tuple[str, str] | None) -> Order:
    """No partition comes first."""
    return _order(partition_name(partition), 0, partition or ())
