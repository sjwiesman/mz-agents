"""Compile finite sets of integer pairs into one DDIR program at definition time."""

import re
from dataclasses import dataclass


def name(label: str) -> str:
    if not re.fullmatch("[a-z][a-z_0-9]*", label):
        raise ValueError(label)
    return label


class Plan:
    def __init__(self):
        self.ports: dict[str, int] = {}
        self.outputs: set[str] = set()
        self.open_cells: set[str] = set()
        self.lines = [
            "-- One closed time contains all source changes for a business decision.",
            "-- The lab supplies a clock on port zero. Rules depend on facts alone.",
            "let now = input 0 : ((),int);",
        ]

    def input(self, label: str, key: str, value: str) -> "Rows":
        if label in self.ports:
            raise ValueError(label)
        port = len(self.ports) + 1
        self.ports[name(label)] = port
        raw = f"source{port}"
        self.lines.extend(
            [
                f"-- {label} is a bag of ({name(key)}, {name(value)}) pairs.",
                f"let {raw} = input {port} : (int,int);",
            ]
        )
        return self.let(key, value, "Several supports for one fact count once.", f"{raw} | distinct")

    def let(self, key: str, value: str, note: str, expr: str) -> "Rows":
        symbol = f"r{len(self.lines)}"
        self.lines.extend([f"-- {note} Result is ({key}, {value}).", f"let {symbol} = {expr};"])
        return Rows(self, key, value, symbol)

    def state(self, key: str, value: str) -> "Opening":
        symbol = f"cell{len(self.lines)}"
        self.lines.extend(
            [
                f"-- Opening ({name(key)}, {name(value)}) pairs are empty on the first cut.",
                f"var {symbol} : (int,int);",
            ]
        )
        self.open_cells.add(symbol)
        return Opening(self, key, value, symbol)

    def output(self, label: str, rows: "Rows"):
        if rows.plan is not self or label in self.outputs:
            raise ValueError(label)
        self.outputs.add(name(label))
        self.lines.append(f'output "{label}" = {rows.symbol};')

    def compile(self) -> str:
        if self.open_cells:
            raise ValueError("missing transition")
        return "\n".join(self.lines) + "\n"


@dataclass(frozen=True)
class Rows:
    plan: Plan
    key: str
    value: str
    symbol: str

    def check(self, other: "Rows", key: str, value: str):
        if other.plan is not self.plan or (other.key, other.value) != (key, value):
            raise ValueError(f"expected ({key}, {value}) in this plan")

    def derive(self, note: str, expr: str) -> "Rows":
        return self.plan.let(self.key, self.value, note, expr)

    def union(self, other: "Rows") -> "Rows":
        self.check(other, self.key, self.value)
        return self.derive("Deduplicate overlapping support.", f"{self.symbol} + {other.symbol} | distinct")

    def minus(self, other: "Rows") -> "Rows":
        self.check(other, self.key, self.value)
        return self.derive("Exclude exact pairs.", f"{self.symbol}(k,v) * !{other.symbol}(k,v) |- (k,v)")

    def without_keys(self, other: "Rows") -> "Rows":
        self.check(other, self.key, other.value)
        return self.derive("Exclude whole keys.", f"{self.symbol}(k,v) * !{other.symbol}(k,_) |- (k,v)")

    def where_keys(self, other: "Rows") -> "Rows":
        self.check(other, self.key, other.value)
        return self.derive(
            "Any matching key suffices.", f"{self.symbol}(k,v) * {other.symbol}(k,_) |- (k,v) | distinct"
        )

    def reverse(self) -> "Rows":
        return self.plan.let(self.value, self.key, "Index by value.", f"{self.symbol} | map((k,v) -> (v,k))")

    def at_least(self, n: int) -> "Rows":
        if type(n) is not int or n < 1:
            raise ValueError(n)
        return self.plan.let(
            self.key,
            "count",
            "Count distinct values per key, then apply the threshold.",
            f"{self.symbol} | map((k,_) -> (k,())) | count | filter((_,n) -> (n,{n}) ge)",
        )

    def entered(self) -> "Rows":
        prior = self.plan.state(self.key, self.value)
        prior.set(self)
        return self.minus(prior)

    def expand(self, edges: "Rows") -> "Rows":
        self.check(edges, self.value, self.value)
        scope = f"reach{len(self.plan.lines)}"
        self.plan.lines.extend(
            [
                "-- Follow zero or more edges from each seed within this cut.",
                "-- Each round extends (key, middle) with (middle, end). Finite",
                "-- domains and set union prevent cycles from adding endless paths.",
                f"{scope}: {{",
                "    let step = seen | map((k,m) -> (m,k))",
                f"                    | join({edges.symbol}, (_, (k,v)) -> (k,v));",
                f"    set seen = {self.symbol} + step | distinct;",
                "}",
            ]
        )
        return self.derive("Publish the settled closure.", f"{scope}::seen")


class Opening(Rows):
    def set(self, closing: Rows):
        self.check(closing, self.key, self.value)
        if self.symbol not in self.plan.open_cells:
            raise ValueError("multiple transitions")
        self.plan.open_cells.remove(self.symbol)
        self.plan.lines.extend(
            [
                "-- All cells take their closing sets together on the next tick.",
                f"set {self.symbol} = {closing.symbol};",
            ]
        )
