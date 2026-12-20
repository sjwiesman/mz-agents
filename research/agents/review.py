"""A live review inbox with an independent, per-id sequential reference."""

import asyncio
from collections import Counter
from dataclasses import dataclass
from random import Random

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server

from .model import HERE


@dataclass(frozen=True)
class Frame:
    proposals: tuple[tuple[int, int], ...] = ()
    grants: tuple[int, ...] = ()
    votes: tuple[tuple[int, int, int], ...] = ()


def example():
    yield Frame(((8, 3),), (8,))
    yield Frame(((9, 3),), (9,), ((8, 3, 1),))
    yield Frame(((9, 3),), (), ((9, 3, 2),))
    yield Frame(((9, 3),), (9,), ((9, 3, 2),))
    yield Frame(((9, 3),), (9,), ((9, 3, 2),))
    yield Frame(((9, 3),), (9,), ((9, 3, 4),))
    yield Frame()


def step(t, f, previous, done):
    if done or len(f.proposals) != 1:
        return None, done
    revision, choice = f.proposals[0]
    if f.grants != (revision,):
        return None, None
    if previous and previous[:2] == (revision, choice):
        if f.votes == (previous,):
            return None, (*previous, t)
        return previous, None
    return (revision, choice, t), None


async def probe(seed=18, count=64):
    rng = Random(seed)
    example_frames = list(example())
    pending, done, old = {}, {}, Counter()
    log = []
    async with server((HERE / "review.ddp").read_text(), ("proposals", "grants", "votes", "clock")) as db:
        for t in range(1, count + 1):
            frames = {0: example_frames[t - 1] if t <= len(example_frames) else Frame()}
            for key in range(1, 33):
                rev = 1 if rng.random() < 0.8 else 2
                proposal = ((rev, 7),)
                grant = (rev,)
                vote = (pending.get(key, (1, 7, 1)),)
                frames[key] = Frame(
                    proposal * rng.choice([0, 1, 1, 1, 1, 1, 2]),
                    grant * rng.choice([0, 1, 1, 1, 1, 1, 2]) if rng.random() < 0.9 else (3,),
                    vote * rng.choice([0, 0, 0, 0, 1, 2]),
                )
            now = Counter()
            edits = [*pulse("clock", (), t, t)]
            for k, frame in frames.items():
                for p in frame.proposals:
                    now["proposals", k, p] += 1
                for g in frame.grants:
                    now["grants", k, g] += 1
                for v in frame.votes:
                    edits.extend(pulse("votes", k, v, t))
                review, auth = step(t, frame, pending.pop(k, None), done.get(k))
                if auth:
                    done[k] = auth
                if review:
                    pending[k] = review
            diffs = now.copy()
            diffs.subtract(old)
            edits.extend((channel, Update(k, v, d)) for (channel, k, v), d in diffs.items() if d)
            old = now
            rng.shuffle(edits)
            await db.advance(edits)
            for name, expected in (("pending", pending), ("authorized", done)):
                rows = await db.peek(name, t)
                assert Counter(rows) == Counter(Update(k, v) for k, v in expected.items()), (name, t, rows, expected)
            if t <= len(example_frames):
                log.append((t, pending.get(0), done.get(0)))
    return log


if __name__ == "__main__":
    print(asyncio.run(probe()))
