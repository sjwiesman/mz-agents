"""Compare what the dataflow decided with what a reader of the database sees.

The bridge turns rows of the dataflow into rows of two tables. Its input is copied here before it runs. Each
commit must then hold exactly those keys, values, balances and operations, under the names that the ledger uses.
Two accounts with equal balances are still two accounts.
"""

from collections import defaultdict
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

from mz_workflows_contracts.values import digest

from .clock import START

if TYPE_CHECKING:
    from .run import World

# The outputs of the dataflow that become versions of a public key.
KINDS = ("live", "standing", "bindings", "balances", "releases", "waiting", "missing_rows", "failures")
# The kinds whose value is published as it is, and the column that has it.
PLAIN = {"live": 4, "standing": 4, "releases": 4, "balances": 14}


class Publication:
    def __init__(self, world: "World"):
        self.world = world
        # What the dataflow said at each epoch, until a commit shows it.
        self.owed: dict[int, tuple[dict[tuple[str, str, str], Any], list[tuple]]] = {}
        # What every public key should hold. None is a tombstone.
        self.heads: dict[tuple[str, str, str], Any] = {}
        self.versions = self.logged = 0

    def follow(self, batches: Iterator[tuple[int, dict[str, list]]]) -> Iterator[tuple[int, dict[str, list]]]:
        """Copy the rows on their way to the bridge."""
        for stamp, delta in batches:
            rows: dict[tuple[str, str, str], Any] = {}
            for kind in KINDS:
                for row in delta.get(kind, ()):
                    if row.diff > 0:
                        rows[kind, *row.key] = row.value
                    elif kind != "releases":
                        rows.setdefault((kind, *row.key), None)
            history = [(row.key, *row.value) for row in delta.get("history", ()) if row.diff > 0]
            for resource, operation, _, kind, *_, start in history:
                prefix = digest("nonce", self.world.engine.session)[:32]
                if not operation.startswith(prefix):
                    self.world.result.broke("operation identity", "an operation lost its session")
                # A local grant has no worker pin. Promotion keeps the
                # original acquisition even when its hold starts earlier.
                if start == stamp and kind != "promote" and operation != prefix + f"{stamp:019d}"[::-1] + resource:
                    self.world.result.broke("operation identity", f"{resource} has the wrong local ID at {stamp}")
            if rows or history:
                self.owed[stamp] = rows, history
            yield stamp, delta

    def check(self):
        """One commit has one epoch. It leaves nothing out, adds nothing and renames nothing."""
        db = self.world.db
        versions, self.versions = db.versions[self.versions :], len(db.versions)
        logged, self.logged = db.log[self.logged :], len(db.log)
        if not versions and not logged:
            return
        epochs = {row[3] for row in versions} | {row["settled_at"] for row in logged}
        want: dict[tuple[str, str, str], Any] = {}
        operations: list[tuple] = []
        for epoch in sorted(epochs):
            rows, history = self.owed.pop(epoch, ({}, []))
            want |= rows
            operations += history
        self.heads |= want
        found = defaultdict(list)
        for row in versions:
            found[row[:3]].append(row)
        for key in sorted(want.keys() | found.keys()):
            what = f"{key} at {[epoch - START for epoch in sorted(epochs)]}"
            if len(found[key]) != 1 or key not in want:
                self.world.result.broke("published", f"{what} has {len(found[key])} versions")
                continue
            row, value = found[key][0], want[key]
            # The bridge encodes the other kinds, and then only a tombstone looks the same on both sides.
            same = row[PLAIN[key[0]]] == value if key[0] in PLAIN else (row[4] is None) == (value is None)
            if not same:
                self.world.result.broke("published", f"{what} is {row}, expected {value!r}")
        for row, (resource, operation, owner, kind, action, subkey, target, old, answer, status, _) in zip(
            logged, operations, strict=False
        ):
            expected = dict(
                operation=operation,
                owner=":".join(owner),
                resource=resource,
                kind=kind,
                action=action,
                subkey=subkey,
                target=target or None,
                previous=old or None,
                result=answer if status == "result" else None,
                status=status,
            )
            if any(row[name] != value for name, value in expected.items()):
                self.world.result.broke("published", f"an operation is {row}, expected {expected}")
        if len(logged) != len(operations):
            self.world.result.broke("published", f"{len(logged)} operations for {len(operations)} of the ledger")
        self.world.reach("compared a publication with the ledger")

    def end(self):
        """The heads that a reader selects, and what never became visible."""
        heads = {key: row[PLAIN[key[0]]] for key, row in self.world.db.heads.items() if key[0] in PLAIN}
        for key in sorted(heads.keys() | self.heads.keys()):
            if key[0] in PLAIN and (key not in heads or key not in self.heads or heads[key] != self.heads[key]):
                self.world.result.broke("published", f"{key} is {heads.get(key)!r}, expected {self.heads.get(key)!r}")
        if self.owed:
            self.world.result.broke("published", f"nobody saw epochs {[epoch - START for epoch in self.owed]}")
