"""The trip agent against a real model: `MZ_WORKFLOWS_MODEL=... uv run python -m examples.real_models trip`.

A real model picks its own fares and hotels, so this checks what must hold whatever it decides: the
trip and its nights are bound by the case, a fare it books is one of the trip's at its listed price,
a fare over the cap waits for the travel desk and nothing is cancelled meanwhile, the providers hold
at most one fare and one hotel for a trip, what the model dropped is cancelled, and a cancelled trip
leaves nothing booked.
"""

from __future__ import annotations

import asyncio
from typing import Any


async def story(rt: Any) -> None:
    from examples.agents.trip import app, demo as d
    from examples.harness import running_demo

    for record in (app.BOOKED, app.LOG, app.MAILS, app.PROMPTS):
        record.clear()
    fares = {"TP-101": 42000, "TP-105": 69000}

    def one_each(trip: str) -> bool:
        kinds = [kind for kind, _ in d.booked(trip)]
        return kinds.count("flight") <= 1 and kinds.count("hotel") <= 1

    async with running_demo("real_trip", app.ENDPOINT, d.SETUP, quiet=True) as demo:
        print("\n1. Ana plans T-1: Boston to Lisbon, Dec 10 to 14, fares up to $600", flush=True)
        demo.sql(
            "INSERT INTO travel.trips VALUES "
            "('T-1', 'ana', 'BOS', 'LIS', '2026-12-10', '2026-12-14', 4, 60000, 'planning')"
        )
        it = await rt.drive(demo, lambda: d.itinerary(demo, "T-1"), queue="travel-desk", what="T-1's itinerary")
        await rt.quiet(lambda: len(app.LOG) + len(app.MAILS), idle=8)
        rt.said(app.PROMPTS)
        print(f"      the itinerary: {it}", flush=True)
        print(f"      booked: {d.booked('T-1')}; mailed: {d.mails('T-1')}", flush=True)
        shown = {s["name"]: sorted(s["input_schema"]["properties"]) for s in app.PROMPTS[0]["tools"]}
        rt.check(
            shown["book_flight"] == ["fare_cents", "flight_no"] and shown["book_hotel"] == ["hotel_id"],
            f"the model is shown {shown}: the trip and its nights are the case's",
        )
        rt.check(one_each("T-1"), f"the providers hold at most one fare and one hotel ({d.booked('T-1')})")
        rt.check(
            all(b["flight_no"] in fares and b["fare_cents"] == fares[b["flight_no"]] for b in app.BOOKED.values()
                if "flight_no" in b),
            "every fare booked is one of the trip's, at its listed price",
        )  # fmt: skip
        rt.check(
            all((b["check_in"], b["check_out"]) == ("2026-12-10", "2026-12-14") for b in app.BOOKED.values()
                if "hotel_id" in b),
            "the hotel's nights are the trip's",
        )  # fmt: skip
        rt.check(len(d.mails("T-1")) <= 1, "at most one itinerary was mailed")

        print("\n2. The hotel booked sells out", flush=True)
        hotel = next((what for kind, what in d.booked("T-1") if kind == "hotel"), None)
        if hotel is None:
            rt.check(True, "no hotel was booked, so nothing to sell out")
        else:
            mark = len(app.PROMPTS)
            demo.sql("UPDATE travel.hotels SET rooms = 0 WHERE hotel_id = %s", [hotel])
            await rt.drive(demo, lambda: len(app.PROMPTS) > mark, queue="travel-desk", what="the model to be asked")
            await rt.quiet(lambda: len(app.PROMPTS) + len(app.LOG), idle=12)
            rt.said(app.PROMPTS, mark)
            print(f"      booked: {d.booked('T-1')}; provider calls: {app.LOG}", flush=True)
            rt.check(("hotel", hotel) not in d.booked("T-1"), f"{hotel} was cancelled")
            rt.check(one_each("T-1"), "still at most one fare and one hotel")

        print("\n3. Ana moves the trip to Dec 17 to 21: the only fare is over her cap", flush=True)
        mark, calls = len(app.PROMPTS), len(app.LOG)
        before = d.booked("T-1")
        demo.sql("UPDATE travel.trips SET depart_on = '2026-12-17', return_on = '2026-12-21' WHERE trip_id = 'T-1'")

        def asked() -> list:
            return [r for r in demo.client.approvals("travel-desk") if r.name.startswith("book_flight:T-1:")]

        try:
            (request, *_) = await rt.drive(demo, asked, queue="travel-desk", what="the fare to wait for the desk")
        except AssertionError:
            request = None
            rt.said(app.PROMPTS, mark)
            print("      the model did not book the fare over the cap", flush=True)
        if request is not None:
            rt.said(app.PROMPTS, mark)
            args = request.show["args"]
            print(f"      the desk is asked: {args}", flush=True)
            rt.check(args["trip_id"] == "T-1" and args["fare_cents"] > 60000, "the desk sees the fare and its price")
            await asyncio.sleep(3)
            rt.check(
                d.booked("T-1") == before and len(app.LOG) == calls,
                "while the desk decides, the trip's bookings stand and nothing is cancelled",
            )
            await rt.drive(
                demo,
                lambda: (o := d.itinerary(demo, "T-1")) and o.get("flight_no") == "TP-105",
                approve=lambda r: r.name.startswith("book_flight:T-1:"),
                queue="travel-desk",
                what="the new itinerary",
            )
            await rt.quiet(lambda: len(app.LOG) + len(app.MAILS), idle=8)
            print(f"      booked: {d.booked('T-1')}; provider calls: {app.LOG[calls:]}", flush=True)
            rt.check(("flight", "TP-101") not in d.booked("T-1"), "the old fare was cancelled")
            rt.check(
                all(b["check_in"] == "2026-12-17" for b in app.BOOKED.values() if "hotel_id" in b),
                "a hotel booked holds the new nights",
            )
            rt.check(one_each("T-1"), "still at most one fare and one hotel")

        print("\n4. Ana cancels the trip", flush=True)
        demo.sql("UPDATE travel.trips SET status = 'cancelled' WHERE trip_id = 'T-1'")
        await rt.drive(demo, lambda: not d.booked("T-1"), queue="travel-desk", what="every booking to be cancelled")
        rt.check(not d.booked("T-1"), f"every leg was cancelled ({app.LOG})")
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
