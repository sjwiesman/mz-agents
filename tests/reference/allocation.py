"""Independent value-based oracle for the unit-counting capacity resolver."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import NamedTuple

from mz_workflows.sdk.policy import integer
from mz_workflows.sdk.spans import pack


class Leg(NamedTuple):
    key: str
    units: int


@dataclass(frozen=True)
class Capacity:
    name: str

    def key(self, partition: str) -> str:
        if not isinstance(partition, str) or not partition:
            raise ValueError("missing partition")
        return pack(("capacity", self.name, partition))

    def consume(self, partition: str, units: int) -> Leg:
        return Leg(self.key(partition), integer(units, minimum=1))

    def credit(self, partition: str, units: int) -> Leg:
        return Leg(self.key(partition), -integer(units, minimum=1))


class Change(NamedTuple):
    # Only a pending review can freeze value or release an existing hold.
    required: int = 0
    quantity: int = 0
    held: int = 0

    def add(self, leg: Leg):
        return Change(self.required + max(leg.units, 0), self.quantity + leg.units)

    def value(self, price: int) -> tuple[int, int]:
        return self.required * price + max(self.held, 0), self.quantity * price + self.held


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
