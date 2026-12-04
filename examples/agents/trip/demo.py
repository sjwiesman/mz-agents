"""A trip-planning agent's saga, played by a real model: Ana plans a trip to Lisbon, the hotel booked
sells out, she moves the trip to dates whose only fare is over her cap, and she cancels it.

A real model picks its own fares and hotels, so this checks what must hold whatever it decides: the
trip and its nights are bound by the case, a fare it books is one of the trip's at its listed price,
a fare over the cap waits for the travel desk and nothing is cancelled meanwhile, the providers hold
at most one fare and one hotel for a trip, what the model dropped is cancelled, and a cancelled trip
leaves nothing booked.

    MZ_WORKFLOWS_MODEL=anthropic:<model> uv run python -m examples.agents.trip.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents import story
from examples.agents.trip import app
from examples.harness import Demo, main, running_demo

SETUP = """
CREATE SCHEMA travel;
CREATE TABLE travel.trips (trip_id text, traveller text, origin text, city text, depart_on text, return_on text,
                           nights int, fare_cap_cents int, status text);
CREATE TABLE travel.fares (flight_no text, origin text, dest text, out_on text, back_on text, fare_cents int,
                           seats int);
CREATE TABLE travel.hotels (hotel_id text, city text, nightly_cents int, rooms int);
CREATE VIEW travel.open_trips AS
    SELECT trip_id, traveller, origin, city, depart_on, return_on, nights, fare_cap_cents FROM travel.trips
    WHERE status = 'planning';
CREATE VIEW travel.trip_flights AS
    SELECT t.trip_id,
           jsonb_agg(jsonb_build_object('flight_no', f.flight_no, 'fare_cents', f.fare_cents) ORDER BY f.flight_no)
               AS listed
    FROM travel.open_trips t
    JOIN travel.fares f ON f.origin = t.origin AND f.dest = t.city AND f.out_on = t.depart_on
                       AND f.back_on = t.return_on AND f.seats > 0
    GROUP BY t.trip_id;
CREATE VIEW travel.trip_hotels AS
    SELECT t.trip_id,
           jsonb_agg(jsonb_build_object('hotel_id', h.hotel_id, 'total_cents', h.nightly_cents * t.nights)
                     ORDER BY h.hotel_id) AS listed
    FROM travel.open_trips t JOIN travel.hotels h ON h.city = t.city AND h.rooms > 0
    GROUP BY t.trip_id;
INSERT INTO travel.fares VALUES
    ('TP-101', 'BOS', 'LIS', '2026-12-10', '2026-12-14', 42000, 9),
    ('TP-105', 'BOS', 'LIS', '2026-12-17', '2026-12-21', 69000, 4),
    ('TP-201', 'BOS', 'OPO', '2027-01-08', '2027-01-11', 30000, 5),
    ('TP-203', 'BOS', 'OPO', '2027-01-08', '2027-01-11', 32000, 5);
INSERT INTO travel.hotels VALUES
    ('H-ALFAMA', 'LIS', 15000, 1),
    ('H-BAIXA', 'LIS', 18000, 3),
    ('H-RIBEIRA', 'OPO', 12000, 2),
    ('H-FOZ', 'OPO', 16000, 2);
"""


def itinerary(demo: Demo, trip: str) -> dict | None:
    return demo.client.outcome("trip_plan", trip)


def booked(trip: str) -> list[tuple[str, str]]:
    """What the providers hold for a trip, as (kind, what) pairs."""
    held = [b for b in app.BOOKED.values() if b["trip_id"] == trip]
    return sorted(("flight", b["flight_no"]) if "flight_no" in b else ("hotel", b["hotel_id"]) for b in held)


def mails(trip: str) -> list[str]:
    return [m["itinerary"] for m in app.MAILS if m["trip_id"] == trip]


def one_each(trip: str) -> bool:
    """The providers hold at most one fare and one hotel for `trip`."""
    kinds = [kind for kind, _ in booked(trip)]
    return kinds.count("flight") <= 1 and kinds.count("hotel") <= 1


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    story.start()
    for record in (app.BOOKED, app.LOG, app.MAILS, app.PROMPTS):
        record.clear()
    fares = {"TP-101": 42000, "TP-105": 69000}
    async with running_demo("agent_trip", app.ENDPOINT, SETUP, keep=keep, quiet=quiet) as demo:
        print("\n1. Ana plans T-1: Boston to Lisbon, Dec 10 to 14, fares up to $600", flush=True)
        demo.sql(
            "INSERT INTO travel.trips VALUES "
            "('T-1', 'ana', 'BOS', 'LIS', '2026-12-10', '2026-12-14', 4, 60000, 'planning')"
        )
        it = await story.drive(demo, lambda: itinerary(demo, "T-1"), queue="travel-desk", what="T-1's itinerary")
        await story.quiet(lambda: len(app.LOG) + len(app.MAILS), idle=8)
        story.said(app.PROMPTS)
        print(f"      the itinerary: {it}", flush=True)
        print(f"      booked: {booked('T-1')}; mailed: {mails('T-1')}", flush=True)
        shown = {s["name"]: sorted(s["input_schema"]["properties"]) for s in app.PROMPTS[0]["tools"]}
        story.check(
            shown["book_flight"] == ["fare_cents", "flight_no"] and shown["book_hotel"] == ["hotel_id"],
            f"the model is shown {shown}: the trip and its nights are the case's",
        )
        story.check(one_each("T-1"), f"the providers hold at most one fare and one hotel ({booked('T-1')})")
        story.check(
            all(b["flight_no"] in fares and b["fare_cents"] == fares[b["flight_no"]] for b in app.BOOKED.values()
                if "flight_no" in b),
            "every fare booked is one of the trip's, at its listed price",
        )  # fmt: skip
        story.check(
            all((b["check_in"], b["check_out"]) == ("2026-12-10", "2026-12-14") for b in app.BOOKED.values()
                if "hotel_id" in b),
            "the hotel's nights are the trip's",
        )  # fmt: skip
        story.check(len(mails("T-1")) <= 1, "at most one itinerary was mailed")

        print("\n2. The hotel booked sells out", flush=True)
        hotel = next((what for kind, what in booked("T-1") if kind == "hotel"), None)
        if hotel is None:
            story.check(True, "no hotel was booked, so nothing to sell out")
        else:
            mark = len(app.PROMPTS)
            demo.sql("UPDATE travel.hotels SET rooms = 0 WHERE hotel_id = %s", [hotel])
            await story.drive(demo, lambda: len(app.PROMPTS) > mark, queue="travel-desk", what="the model to be asked")
            await story.quiet(lambda: len(app.PROMPTS) + len(app.LOG), idle=12)
            story.said(app.PROMPTS, mark)
            print(f"      booked: {booked('T-1')}; provider calls: {app.LOG}", flush=True)
            story.check(("hotel", hotel) not in booked("T-1"), f"{hotel} was cancelled")
            story.check(one_each("T-1"), "still at most one fare and one hotel")

        print("\n3. Ana moves the trip to Dec 17 to 21: the only fare is over her cap", flush=True)
        mark, calls = len(app.PROMPTS), len(app.LOG)
        before = booked("T-1")
        demo.sql("UPDATE travel.trips SET depart_on = '2026-12-17', return_on = '2026-12-21' WHERE trip_id = 'T-1'")

        def asked() -> list:
            return [r for r in demo.client.approvals("travel-desk") if r.name.startswith("book_flight:T-1:")]

        try:
            (request, *_) = await story.drive(demo, asked, queue="travel-desk", what="the fare to wait for the desk")
        except AssertionError:
            request = None
            story.said(app.PROMPTS, mark)
            print("      the model did not book the fare over the cap", flush=True)
        if request is not None:
            story.said(app.PROMPTS, mark)
            args = request.show["args"]
            print(f"      the desk is asked: {args}", flush=True)
            story.check(args["trip_id"] == "T-1" and args["fare_cents"] > 60000, "the desk sees the fare and its price")
            await asyncio.sleep(3)
            story.check(
                booked("T-1") == before and len(app.LOG) == calls,
                "while the desk decides, the trip's bookings stand and nothing is cancelled",
            )
            await story.drive(
                demo,
                lambda: (o := itinerary(demo, "T-1")) and o.get("flight_no") == "TP-105",
                approve=lambda r: r.name.startswith("book_flight:T-1:"),
                queue="travel-desk",
                what="the new itinerary",
            )
            await story.quiet(lambda: len(app.LOG) + len(app.MAILS), idle=8)
            print(f"      booked: {booked('T-1')}; provider calls: {app.LOG[calls:]}", flush=True)
            story.check(("flight", "TP-101") not in booked("T-1"), "the old fare was cancelled")
            story.check(
                all(b["check_in"] == "2026-12-17" for b in app.BOOKED.values() if "hotel_id" in b),
                "a hotel booked holds the new nights",
            )
            story.check(one_each("T-1"), "still at most one fare and one hotel")

        print("\n4. Ana cancels the trip", flush=True)
        demo.sql("UPDATE travel.trips SET status = 'cancelled' WHERE trip_id = 'T-1'")
        await story.drive(demo, lambda: not booked("T-1"), queue="travel-desk", what="every booking to be cancelled")
        story.check(not booked("T-1"), f"every leg was cancelled ({app.LOG})")
        print(f"   model turns: {len(app.PROMPTS)}", flush=True)
    story.finish()


if __name__ == "__main__":
    main(run)
