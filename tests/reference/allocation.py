"""Executable candidate surface for local allocations. Only the trusted adapter emits proposals."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import NamedTuple

from mz_workflows.sdk.policy import integer
from mz_workflows.sdk.spans import pack


@dataclass(frozen=True)
class Marked:
    """Quantity in the resource's variable unit. Plain integers have a fixed value."""

    quantity: int


class Leg(NamedTuple):
    key: str
    fixed: int
    quantity: int


@dataclass(frozen=True)
class Capacity:
    name: str

    def key(self, partition: str) -> str:
        if not isinstance(partition, str) or not partition:
            raise ValueError("missing partition")
        return pack(("capacity", self.name, partition))

    def consume(self, partition: str, amount: int | Marked) -> Leg:
        if isinstance(amount, Marked):
            return Leg(self.key(partition), 0, integer(amount.quantity, minimum=1))
        return Leg(self.key(partition), integer(amount, minimum=1), 0)

    def credit(self, partition: str, amount: int | Marked) -> Leg:
        k, fixed, qty = self.consume(partition, amount)
        return Leg(k, -fixed, -qty)


class Change(NamedTuple):
    # Requirements are tested before applying any credits in the same allocation.
    require_fixed: int = 0
    require_quantity: int = 0
    fixed: int = 0
    quantity: int = 0

    def add(self, leg: Leg):
        return Change(
            self.require_fixed + max(leg.fixed, 0),
            self.require_quantity + max(leg.quantity, 0),
            self.fixed + leg.fixed,
            self.quantity + leg.quantity,
        )

    def value(self, price: int) -> tuple[int, int]:
        return self.require_fixed + price * self.require_quantity, self.fixed + price * self.quantity


@dataclass(frozen=True)
class Allocation:
    key: str
    changes: dict[str, Change]


@dataclass
class App:
    names: set[str] = field(default_factory=set)

    def capacity(self, name: str) -> Capacity:
        if not name or name in self.names:
            raise ValueError("expected a fresh capacity name")
        self.names.add(name)
        return Capacity(name)

    def allocation[T](self, *, key: Callable[[T], str]):
        def register(fn: Callable[[T], Iterable[Leg]]):
            name = getattr(fn, "__name__", None)
            if not name or name in self.names:
                raise ValueError("expected a named allocation")
            self.names.add(name)

            def bind(value: T) -> Allocation:
                identity = key(value)
                if not isinstance(identity, str) or not identity:
                    raise ValueError("expected a business key")
                changes: dict[str, Change] = {}
                for leg in fn(value):
                    changes[leg.key] = changes.get(leg.key, Change()).add(leg)
                if not changes:
                    raise ValueError("empty allocation")
                return Allocation(pack((name, identity)), changes)

            return bind

        return register


@dataclass(frozen=True)
class Final:
    value: str
    allocation: Allocation
    otherwise: str


class Ctx:
    def finalize(self, value: str, *, subject_to: Allocation, otherwise: str) -> Final:
        """A pure return value. No provider operation runs during evaluation."""
        return Final(value, subject_to, otherwise)
