"""Separate preference recall from deciding when to interrupt. No real mail or user data."""

import asyncio
from collections import Counter
from dataclasses import dataclass
from random import Random

from research.agents.model import Tape

from .judgment import MAIL, PATH, observe


@dataclass(frozen=True)
class Evidence:
    person: int
    revision: int
    preference: int


@dataclass(frozen=True)
class Day:
    person: int
    day: int
    truth: Evidence
    observations: tuple[Evidence, ...]
    inbox: tuple[tuple[int, int], ...]


def month(people=100):
    """A new preference epoch starts at days 10 and 20. A stale correction
    can arrive later. Each event is explicit feedback from its originator.
    """
    rng = Random(23)
    for d in range(30):
        for p in range(people):
            epoch = d // 10
            pref = (p + epoch) % 2
            actual = Evidence(p, epoch, pref)
            receipts = []
            if d % 10 == 0:
                receipts.append(actual)
            if d >= 10 and d % 10 == 2:
                receipts.append(Evidence(p, epoch - 1, 1 - pref))
            if d % 10 == 5:
                receipts.append(actual)
            inbox = tuple((h, rng.randrange(len(MAIL))) for h in range(6, 22, 2))
            yield Day(p, d, actual, tuple(receipts), inbox)


def score(labels, memory, policy, people=100):
    """Messages expire before the next slot. Two interruptions per day in normal hours.
    An urgent decision earns 5 points, VIP mail 1, an unwanted page costs 3.
    A user's fixed focus blocks apply to every capped strategy.
    """
    s = Counter()
    profiles = {}
    experience = Counter()
    today = Counter()
    for case in month(people):
        # A later message from another inbox today is also in the future.
        if case.person == 0:
            experience.update(today)
            today.clear()
        key = 0 if memory == "pool" else case.person
        for update in case.observations:
            previous = profiles.get(key)
            if memory == "first" and previous:
                continue
            if memory == "version" and previous and previous.revision > update.revision:
                continue
            profiles[key] = update
        profile = profiles[key]
        if profile.person != case.person:
            s["foreign_days"] += 1
        if profile.preference != case.truth.preference:
            s["wrong_days"] += 1
        available = 2
        feasible = []
        future = []
        for t, k in case.inbox:
            truth = MAIL[k][1 + case.truth.preference]
            prediction = labels[f"mail{profile.preference}"][k]
            importance = 5 if MAIL[k][1:] == ("now", "now") else 1
            # Simulated fixed calendar. Hard rules are external to the model.
            quiet = t < 8 or t >= 20 or (t + case.person + case.day) % 7 == 0
            routine = labels["mail0"][k] != labels["mail1"][k]
            if not quiet and prediction == "now" and not routine:
                future.append(t)
            if not quiet and truth == "now":
                feasible.append(importance)
            if truth == "now":
                s["wanted"] += 1
            if prediction == "clarify":
                s["questions"] += 1
            if prediction != "now":
                continue
            # The reservation rule uses the two model projections, never the
            # hidden desired label. Only a preference-sensitive page can wait.
            if policy != "all" and (not available or quiet):
                continue
            if policy == "reserve" and routine and available == 1 and t < 18:
                continue
            # Only completed histories contribute, including missed requests.
            if policy == "learn" and routine and available == 1 and 5 * experience[t] > experience["days"]:
                continue
            s["pages"] += 1
            s["quiet"] += int(quiet)
            available -= 1
            if truth != "now":
                s["unwanted"] += 1
                s["utility"] -= 3
            else:
                s["reached"] += 1
                s["critical"] += int(importance == 5)
                s["utility"] += importance
        s["ceiling"] += sum(sorted(feasible, reverse=True)[:2])
        today["days"] += 1
        for hour, _ in case.inbox:
            today[hour] += int(any(t > hour for t in future))
    return s


async def main():
    labels = await observe(Tape(path=PATH))
    for memory in ("first", "latest", "pool", "version"):
        for policy in ("all", "first", "reserve", "learn") if memory == "version" else ("first",):
            print(memory, policy, dict(score(labels, memory, policy)))


if __name__ == "__main__":
    asyncio.run(main())
