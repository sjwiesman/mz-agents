"""Reference planner for one unit per request. Only a proposal until validated."""

from dataclasses import dataclass, field


@dataclass
class Matching:
    options: dict[int, tuple[int, ...]] = field(default_factory=dict)
    held: dict[int, int] = field(default_factory=dict)
    protected: set[int] = field(default_factory=set)

    def propose(self, changes: dict[int, tuple[int, ...]], *, sticky: bool):
        """Repair only the affected connected component. Empty choices withdraw."""
        # Include old edges when finding the component. Deleting a bridge
        # can leave an open unit in the component on the other side.
        affected = set(changes)
        units = set()
        edges = {
            r: set(self.options.get(r, ())) | set(changes.get(r, ())) for r in self.options.keys() | changes.keys()
        }
        while True:
            units.update(u for r in affected for u in edges[r])
            touched = {r for r, e in edges.items() if e & units}
            if touched <= affected:
                break
            affected.update(touched)
        current = self.options | changes
        result = {u: r for r, u in self.held.items() if r not in affected or r in self.protected or u in current[r]}
        locked = set(result.values()) if sticky else self.protected

        def augment(r, seen):
            for u in current[r]:
                if u in seen:
                    continue
                seen.add(u)
                owner = result.get(u)
                if owner is None or (owner not in locked and augment(owner, seen)):
                    result[u] = r
                    return True
            return False

        for r in sorted(affected - set(result.values())):
            augment(r, set())
        return {u_owner: u for u, u_owner in result.items()}, affected
