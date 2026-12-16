"""Replay a missed departure on a real DDIR runtime and scratch Materialize database."""

import argparse
import asyncio
import json
from pathlib import Path
from time import monotonic

from examples.agents import provider
from examples.agents.dispatch.app import EXPECTED, NOTICES, build
from examples.sandbox import sandbox

HERE = Path(__file__).parent


async def run(*, cohorts=1, seconds=12, live=False, workers=6):
    if live:
        provider.api_key()
    app = build(cohorts, seconds, live)

    def setup(db):
        for stmt in (HERE / "setup.sql").read_text().split(";"):
            if stmt.strip():
                db.execute(stmt)
        with db.cursor() as cur:
            cur.executemany("INSERT INTO app.notices VALUES (%s,%s)", list(NOTICES.items()))
        db.execute("INSERT INTO app.gate_events SELECT depot,1,false FROM app.notices")

    frames = []
    start = monotonic()
    async with sandbox(app, setup, workers=workers) as demo, asyncio.timeout(150 + seconds):
        db = demo.db

        async def settle():
            await demo.drain.wait()

        def count(query):
            return demo.rows(query)[0][0]

        async def until(test, what):
            for _ in range(1000 + seconds * 20):
                if test():
                    return
                await asyncio.sleep(0.05)
            raise TimeoutError(what)

        def capture(title, detail):
            rows = demo.rows("SELECT id,depot,chilled,state FROM app.queue ORDER BY id")
            usage = {
                name: int(n)
                for name, n in demo.rows("SELECT partition_key,used FROM capacity_usage WHERE source='couriers'")
            }
            for n in usage.values():
                assert 0 <= n <= 300 * cohorts
            states = {state: sum(r[3] == state for r in rows) for state in ("ready", "review", "booked", "blocked")}
            assert sum(states.values()) == len(rows)
            booked = count("SELECT count(*) FROM app.booked")
            assert booked == count("SELECT count(DISTINCT id) FROM app.booked")
            assert booked == count("SELECT count(*) FROM operation_history WHERE action='courier' AND status='result'")
            frames.append(
                dict(
                    title=title,
                    detail=detail,
                    loads=rows,
                    usage=usage,
                    states=states,
                    elapsed=round(monotonic() - start, 2),
                    decisions=dict(demo.rows("SELECT value->>'status',count(*) FROM final_outputs GROUP BY 1")),
                )
            )
            print(f"{title:26} {len(rows):4} loads {states}   rolling USD {sum(usage.values())}", flush=True)

        async def arrive(first, last):
            with db.cursor() as cur:
                cur.executemany(
                    "INSERT INTO app.loads VALUES (%s,%s,%s)",
                    [
                        (f"{depot[:2]}-{c:03}-{n}", depot, n == 4)
                        for c in range(cohorts)
                        for depot in NOTICES
                        for n in range(first, last + 1)
                    ],
                )
            await until(
                lambda: count("SELECT count(*) FROM workflow_outputs WHERE workflow='eligible'") == last * 3 * cohorts,
                "rating arriving loads",
            )
            await settle()

        async def submit(round_number):
            # The desk makes one submission per ready load in this wave.
            # A refusal is final for its own key. Later waves can bid again.
            db.execute(
                """INSERT INTO app.requests SELECT id || '@' || %s,id,terms
                          FROM app.queue WHERE state='ready'""",
                (str(round_number),),
            )
            await until(
                lambda: count("SELECT count(*) FROM final_bindings") == count("SELECT attempts FROM app.submitted"),
                "binding submitted requests",
            )
            await settle()

        async def approve(*, close=False):
            tokens = demo.rows("SELECT admission_id FROM pending_decisions")
            with db.transaction(), db.cursor() as cur:
                if close:
                    db.execute("INSERT INTO app.gate_events VALUES ('Joliet',2,true)")
                cur.executemany("INSERT INTO app.votes VALUES (%s,'approved')", tokens)
            await until(lambda: count("SELECT count(*) FROM pending_decisions") == 0, "resolving reviews")
            await until(
                lambda: (
                    count("SELECT count(*) FROM final_outputs")
                    == count("SELECT count(*) FROM workflow_outputs WHERE workflow='dispatch'")
                ),
                "returning dispatch receipts",
            )
            await settle()

        await until(
            lambda: count("SELECT count(*) FROM workflow_outputs WHERE workflow='coverage'") == 3,
            "waiting for the three carrier reports",
        )
        coverage = dict(demo.rows("SELECT row_key,value->>'accepts' FROM workflow_outputs WHERE workflow='coverage'"))
        print("Carrier assessments", coverage, flush=True)
        if coverage != EXPECTED:
            raise ValueError("Carrier interpretation differed from the scenario. Paused for review before booking.")
        await arrive(1, 4)
        capture("Missed departure", "Each depot has three dry loads and one chilled load. Elgin lacks refrigeration.")
        await submit(1)
        capture("Courier bids", "Each depot can hold three $100 runs per group. Excess bids get a final refusal.")
        assert frames[-1]["states"]["review"] == 9 * cohorts
        await approve(close=True)
        capture("Gate closes", "Joliet closes in the same source transaction as approvals. Its open holds release.")
        assert frames[-1]["decisions"]["superseded"] == 3 * cohorts
        await arrive(5, 5)
        await submit(2)
        capture("Late arrivals", "Another dry load arrives at each depot. Only the two open depots can submit.")
        if frames[-1]["states"]["review"]:
            raise RuntimeError("Window elapsed during the second wave. Increase --seconds.")
        await until(
            lambda: count("SELECT count(*) FROM capacity_usage WHERE source='couriers' AND used>0") == 0,
            "aging out booked trips",
        )
        capture("Window clears", "The original bookings stand. Their charges have aged out of the rolling allowance.")
        db.execute("INSERT INTO app.gate_events VALUES ('Joliet',3,false)")
        await until(
            lambda: count("SELECT count(*) FROM app.queue WHERE state='ready'") == 8 * cohorts, "reopening Joliet"
        )
        await submit(3)
        await approve()
        capture("Recovery round", "New requests compete for restored capacity. The desk can see every remaining load.")
        assert frames[-1]["states"] == dict(ready=2 * cohorts, review=0, booked=12 * cohorts, blocked=cohorts)
        return dict(cohorts=cohorts, seconds=seconds, workers=workers, live=live, coverage=coverage, frames=frames)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohorts", type=int, default=1)
    parser.add_argument("--seconds", type=int, default=12)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--openai", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if min(args.cohorts, args.seconds, args.workers) < 1:
        parser.error("cohorts, seconds and workers must be positive")
    report = asyncio.run(run(cohorts=args.cohorts, seconds=args.seconds, live=args.openai, workers=args.workers))
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + "\n")
