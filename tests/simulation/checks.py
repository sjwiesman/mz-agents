"""Independent checks for workload extensions. Use logical publication time, never the wall clock."""

import json
from collections import Counter
from typing import TYPE_CHECKING

from . import copies
from .clock import START
from .workloads import REVIEW_MS, TTL

if TYPE_CHECKING:
    from .run import World


def saga(world: "World", key: str) -> dict | None:
    """Reconstruct a travel command, including a prefix that has yet to settle."""
    owner = f"travel:{key}"
    steps = ("charge", "pack", "ship") if world.schedule.workload == "tour" else ("charge", "ship")
    # Replacing an unknown keeps the position of the original operation.
    operations = {r["operation"]: r for r in world.db.log}
    rows = [r for r in operations.values() if r["owner"] == owner]
    shared = {r["action"]: r for r in operations.values() if r["owner"] == f"advance:{key}" and r["subkey"] == key}
    acquired = []
    reused = False
    ready = 0
    expected = None
    for action in steps:
        if action in shared:
            row = shared[action]
        elif rows and rows[0]["action"] == action and rows[0]["subkey"] == key:
            row = rows.pop(0)
            if row["started_ms"] < ready:
                world.result.broke("saga", f"{owner} started {action} before its predecessor settled")
        else:
            break
        if row["status"] == "unknown":
            break
        ready = max(ready, row["settled_at"])
        if row["status"] == "result":
            if row["owner"] == owner:
                acquired.append(row)
            else:
                reused = True
                world.reach("a saga reused a receipt")
            continue
        # Only the owned successes count, in reverse order. A pending or
        # refused undo forbids all earlier inverses, even without output.
        for original in reversed(acquired):
            if not rows:
                break
            inverse = rows[0]
            if (inverse["action"], inverse["subkey"]) != (original["action"] + "$compensate", original["operation"]):
                break
            rows.pop(0)
            if inverse["started_ms"] < ready:
                world.result.broke("saga", f"{owner} started {inverse['action']} before its predecessor settled")
            ready = inverse["settled_at"]
            if inverse["status"] == "unknown":
                world.reach("a saga awaited an inverse")
                break
            if inverse["status"] == "refusal":
                expected = dict(
                    status="blocked", failed_action=action, compensation=original["action"], reason=inverse["refusal"]
                )
                break
        else:
            expected = dict(status="compensated", failed_action=action, reason=row["refusal"])
            if reused and acquired:
                world.reach("a saga compensated around a reused receipt")
        break
    else:
        expected = dict(status="succeeded", value=f"van for {key}")
    if rows:
        world.result.broke("saga", f"{owner} has unexpected operations {[(r['action'], r['subkey']) for r in rows]}")
    return expected


def decision(world: "World", row: tuple, tables: dict):
    _, workflow, key, epoch, encoded, admission, start, driver, _, _, _, status, _, end, _ = row
    broke = world.result.broke
    if workflow == "bundle":
        page = tables.get("app.pages", {}).get(driver)
        expected = {item["id"] for item in page["items"]} if page else set()
        members = {
            k
            for (kind, name, k), head in world.db.heads.items()
            if kind == "bindings"
            and name == workflow
            and head[5] == admission
            and head[3] == epoch
            and head[4] == json.dumps(f"{driver}/{k}")
        }
        if not expected or members != expected:
            broke(
                "atomic page", f"page {driver} at {epoch - START} bound {sorted(members)}, expected {sorted(expected)}"
            )
        world.reach("a page bound")
    elif workflow in ("settle", "follow", "crew"):
        from . import needs

        needs.decision(world, workflow, key, epoch, json.loads(encoded), tables)
    elif workflow == "sale":
        if json.loads(encoded) != key:
            broke("capacity", f"sale:{key} bound {encoded}")
        world.reach("a sale bound")
    elif workflow == "review" and status == "resolved":
        # A vote counts at its original timestamp even if retracted before progress.
        when, want = start + REVIEW_MS, "expired"
        for stamp, past, _ in world.past:
            if start < stamp < when:
                vote = past.get("app.votes", {}).get(admission, {}).get("outcome")
                if vote in ("yes", "no"):
                    when, want = stamp, "approved" if vote == "yes" else "declined"
        world.reach("a review was " + want)
        if end != when or json.loads(encoded) != want:
            broke("first vote", f"{key} resolved to {encoded} at {end - START}, expected {want} at {when - START}")


def basket(world: "World", row: tuple, tables: dict, build: int):
    _, workflow, key, epoch, encoded, *_ = row
    items = tables["app.carts"][key]["items"]
    prices = tables["app.prices"]
    total = sum(i * prices.get(sku, {}).get("cents", 0) for i, sku in enumerate(items, 1))
    weights = ",".join(str(build * ord(sku[0])) for sku in items)
    value = json.loads(encoded)
    if not isinstance(value, str) or value.count("/") != 2:
        world.result.broke("graph", f"{workflow}:{key} published an invalid basket")
        return
    frozen = value.split("/")[1]
    # The first seal may precede the first published basket by several edits.
    # Its value must come from an actual input, and the same question stays sealed.
    possible = {
        str(past.get("app.prices", {}).get(items[0], {}).get("cents", 0))
        for stamp, past, _ in world.past
        if stamp <= epoch and key in past.get("app.carts", {})
    }
    seal = world.seals.setdefault((key, items[0]), frozen)
    if frozen not in possible or value != f"{total}/{seal}/{weights}":
        world.result.broke(
            "graph", f"{workflow}:{key} at {epoch - START} is {value}, expected {total}/{seal}/{weights}"
        )
    world.reach("a grouped observation reached a reader" if workflow == "report" else "a loop finished")


def bookings(world: "World"):
    """Reconstruct occupancy as a sweep over independent starts and settlements."""
    market = world.schedule.workload == "market"
    name = "places/all" if market else "booked/all"
    delta: Counter[int] = Counter()
    opened = set()
    for row in world.db.log:
        if row["action"] == "book":
            if row["status"] != "unknown":
                world.reach("a booking settled")
            if row["operation"] not in opened:
                opened.add(row["operation"])
                delta[row["started_ms"]] += 1
            if not market and row["status"] == "refusal":
                delta[row["settled_at"]] -= 1
        elif row["action"] == "place" and row["status"] == "result" and row["kind"] != "promote":
            delta[row["settled_at"]] += 1 if row["target"] else -1
    if market:
        for (kind, workflow, _), row in world.db.heads.items():
            if kind == "bindings" and workflow == "sale":
                delta[row[3]] += 1
    used = 0
    for at, diff in sorted(delta.items()):
        used += diff
        tables = next(t for stamp, t, _ in reversed(world.past) if stamp <= at)
        limit = tables.get("app.stock", {}).get("all", {}).get("units", 0)
        if used > limit or used < 0:
            world.result.broke("capacity", f"{name} at {at - START} used {used} of {limit}")
    actual = world.db.balance("used", name)
    if used != actual:
        world.result.broke("balanced", f"{name} used {actual}, expected {used}")


def complete(world: "World", blocked: set[str]):
    """Check every driver, including rows the engine may never have scheduled."""
    if world.schedule.workload == "agents":
        from . import agents

        agents.check(world)
    if world.schedule.workload == "warehouse":
        from . import warehouse

        warehouse.check(world)
    if world.schedule.workload == "accounting":
        from . import accounting

        accounting.check(world)
    if world.schedule.workload == "supplies":
        from . import supplies

        supplies.check(world)
    copies.check(world, blocked)
    if world.schedule.workload == "programs":
        world.programs.complete()
    if world.schedule.workload == "needs":
        from . import needs

        needs.check(world)
    if world.schedule.workload == "keys":
        from . import keys

        keys.check(world, blocked)
    if world.schedule.workload == "timers":
        from . import timers

        timers.check(world)
    db, broke = world.db, world.result.broke
    answers = db.outputs()
    for key in db.tables.get("app.bookings", {}):
        value = answers.get(("ride", key))
        if f"ride:{key}" in blocked:
            if value is not None:
                broke("capacity", f"ride:{key} answered while unknown")
            continue
        calls = [c for c in world.provider.calls if c.action == "book" and c.key == key]
        want = f"ticket for {key}" if any(c.acted is not None for c in calls) else "refused"
        if value != want or not any(r["action"] == "book" and r["subkey"] == key for r in db.log):
            broke("progress", f"ride:{key} got {value}, expected {want} with a settlement")
    for key in db.tables.get("app.holds", {}):
        if answers.get(("park", key)) != key:
            broke("progress", f"park:{key} never got a place")
    for key in db.tables.get("app.sales", {}):
        if world.decided.get(("sale", key)) != key:
            broke("progress", f"sale:{key} never got a place")
    for key in db.tables.get("app.reviews", {}):
        if ("review", key) not in world.decided:
            broke("progress", f"review:{key} never settled")
    for key, page in db.tables.get("app.pages", {}).items():
        if not any(("bundle", item["id"]) in world.decided for item in page["items"]):
            broke("progress", f"unopposed page {key} did not bind")
    for key, payload in db.tables.get("app.payloads", {}).items():
        if answers.get(("echo", key)) != payload["data"]:
            broke("progress", f"payload {key} missing or changed")
    for key in db.tables.get("app.carts", {}):
        if ("basket", key) not in answers or answers["basket", key] != answers.get(("report", key)):
            broke("progress", f"basket and report for {key} have not converged")
    if world.schedule.workload in ("booking", "lookup", "market"):
        bookings(world)
    if world.schedule.workload == "graph":
        expires = {}
        for row in db.log:
            if row["action"] == "weight" and row["status"] == "result":
                resource = row["resource"]
                if row["started_ms"] < expires.get(resource, 0):
                    broke("graph", f"{resource} refreshed before expiry")
                expires[resource] = row["settled_at"] + TTL
