"""A trip-planning agent's saga, narrated and checked: a trip booked, a hotel that sells out, dates that
change past the fare cap and wait for the travel desk, a model that invents a fare and changes its
mind, a model that never decides, and a trip cancelled.

python -m examples.agents.trip.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.agents.trip import app
from examples.harness import Demo, main, running_demo

WAIT = 240  # Seconds. Generous: a shared, busy Materialize can take a while to admit or undo effects.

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


def results(trip: str, turn: int) -> list[dict]:
    """The tool results the model was shown after its `turn`-th turn of `trip`'s newest plan."""
    asked = [r for r in app.PROMPTS if f"trip={trip} " in r["messages"][0]["content"]]
    return next(r for r in reversed(asked) if len(r["messages"]) == 1 + 2 * turn)["messages"][-1]["content"]


async def settled(time_scale: float) -> None:
    await asyncio.sleep(3 / time_scale)  # Three settle windows: anything newly declared would be sent by now.


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    for record in (app.BOOKED, app.LOG, app.MAILS, app.PROMPTS):
        record.clear()
    async with running_demo("agent_trip", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        await planned(demo)
        await sold_out(demo)
        await new_dates(demo, time_scale)
        await invented(demo)
        await undecided(demo, time_scale)
        await cancelled(demo, time_scale)
        demo.say(f"\nmodel turns paid for: {len(app.PROMPTS)}")
        demo.say(f"provider calls, in order: {app.LOG}")


async def planned(demo: Demo) -> None:
    demo.say("\n1. Ana plans T-1: Boston to Lisbon, Dec 10 to 14, fares up to $600")
    demo.sql(
        "INSERT INTO travel.trips VALUES ('T-1', 'ana', 'BOS', 'LIS', '2026-12-10', '2026-12-14', 4, 60000, 'planning')"
    )
    await demo.until(lambda: mails("T-1"), "T-1's itinerary mail", timeout=WAIT)
    it = await demo.until(lambda: itinerary(demo, "T-1"), "T-1's itinerary", timeout=WAIT)
    assert booked("T-1") == [("flight", "TP-101"), ("hotel", "H-ALFAMA")], booked("T-1")
    assert it["total_cents"] == 42000 + 4 * 15000, it
    assert len(app.PROMPTS) == 3  # Read the options, book both, give the itinerary.
    spec = {s["name"]: s for s in app.PROMPTS[0]["tools"]}
    assert list(spec["book_flight"]["input_schema"]["properties"]) == ["flight_no", "fare_cents"]
    assert list(spec["book_hotel"]["input_schema"]["properties"]) == ["hotel_id"]
    assert not demo.client.approvals("travel-desk")
    demo.say(f"   in 3 model turns: {it['summary']}, ${it['total_cents'] // 100}")
    demo.say("   the model was shown book_flight(flight_no, fare_cents) and book_hotel(hotel_id):")
    demo.say("   the trip and its nights are bound by the case")
    demo.say(f"   both bookings confirmed, then the itinerary was mailed: {mails('T-1')}")


async def sold_out(demo: Demo) -> None:
    demo.say("\n2. Hotel Alfama sells its last room to someone else")
    prompts, calls = len(app.PROMPTS), len(app.LOG)
    demo.sql("UPDATE travel.hotels SET rooms = 0 WHERE hotel_id = 'H-ALFAMA'")
    await demo.until(
        lambda: booked("T-1") == [("flight", "TP-101"), ("hotel", "H-BAIXA")], "the rebooked hotel", timeout=WAIT
    )
    it = await demo.until(
        lambda: (o := itinerary(demo, "T-1")) and o["hotel_id"] == "H-BAIXA" and o, "the new itinerary", timeout=WAIT
    )
    await demo.until(lambda: len(mails("T-1")) == 2, "the new itinerary mail", timeout=WAIT)
    assert len(app.PROMPTS) - prompts == 2  # The read replayed; booking and itinerary were asked again.
    assert sorted(app.LOG[calls:]) == ["book hotel H-BAIXA 2026-12-10", "cancel hotel H-ALFAMA"], app.LOG[calls:]
    demo.say("   the hotels row changed, so the model was asked again from the turn that read it")
    demo.say(f"   it booked Baixa instead. The engine compensated the hotel leg only: {app.LOG[calls:]}")
    demo.say(f"   the flight was asked for again with the same fare and is untouched. New mail: {it['summary']!r}")


async def new_dates(demo: Demo, time_scale: float) -> None:
    demo.say("\n3. Ana moves T-1 a week later, Dec 17 to 21. The only fare is $690, over her $600 cap")
    prompts, calls = len(app.PROMPTS), len(app.LOG)
    demo.sql("UPDATE travel.trips SET depart_on = '2026-12-17', return_on = '2026-12-21' WHERE trip_id = 'T-1'")
    (ask,) = await demo.until(
        lambda: demo.client.approvals("travel-desk"), "the fare to wait for the desk", timeout=WAIT
    )
    assert ask.name.startswith("book_flight:T-1:"), ask.name
    assert ask.show["args"] == {"trip_id": "T-1", "flight_no": "TP-105", "fare_cents": 69000}, ask.show
    assert ask.show["chosen_by_model"] == ["fare_cents", "flight_no"]
    await settled(time_scale)
    assert app.LOG[calls:] == [] and booked("T-1") == [("flight", "TP-101"), ("hotel", "H-BAIXA")]
    demo.say(f"   the model booked {ask.show['args']['flight_no']} at ${ask.show['args']['fare_cents'] // 100}:")
    demo.say("   it waits for the travel desk, and the run is pending. The Dec 10 bookings stand:")
    demo.say("   nothing is cancelled until a new itinerary is agreed")
    demo.client.respond(ask, "approved", approver="desk", shown=ask.show)
    await demo.until(
        lambda: (
            booked("T-1") == [("flight", "TP-105"), ("hotel", "H-BAIXA")]
            and any("2026-12-17" in c for c in app.LOG[calls:])
            and len(app.LOG) - calls == 4
        ),
        "the rebooked trip",
        timeout=WAIT,
    )
    it = await demo.until(
        lambda: (o := itinerary(demo, "T-1")) and o["flight_no"] == "TP-105" and o, "the new itinerary", timeout=WAIT
    )
    await demo.until(lambda: len(mails("T-1")) == 3, "the third itinerary mail", timeout=WAIT)
    assert len(app.PROMPTS) - prompts == 3  # A new brief: the model was asked from the start.
    assert sorted(app.LOG[calls:]) == [
        "book flight TP-105",
        "book hotel H-BAIXA 2026-12-17",
        "cancel flight TP-101",
        "cancel hotel H-BAIXA",
    ], app.LOG[calls:]
    demo.say("   the desk approved. The engine cancelled the old fare and the old nights and booked the new:")
    demo.say(f"   {app.LOG[calls:]}")
    demo.say("   the hotel is the same hotel, but its nights are bound from the trip, so new dates are a new booking")
    demo.say(f"   mailed: {it['summary']!r}")


async def invented(demo: Demo) -> None:
    demo.say("\n4. Ben plans T-2 to Porto. The model books a fare it remembers from an advert, then changes its mind")
    prompts = len(app.PROMPTS)
    demo.sql(
        "INSERT INTO travel.trips VALUES ('T-2', 'ben', 'BOS', 'OPO', '2027-01-08', '2027-01-11', 3, 60000, 'planning')"
    )
    it = await demo.until(lambda: itinerary(demo, "T-2"), "T-2's itinerary", timeout=WAIT)
    await demo.until(lambda: mails("T-2"), "T-2's itinerary mail", timeout=WAIT)
    assert booked("T-2") == [("flight", "TP-201"), ("hotel", "H-RIBEIRA")], booked("T-2")
    assert len(app.PROMPTS) - prompts == 5  # Read, invented fare, pricier fare, cheaper fare, itinerary.
    refused = results("T-2", 2)[0]
    assert refused["is_error"] and "not one of this trip's fares" in refused["content"], refused
    replaced = results("T-2", 4)[0]
    assert "replaces your earlier request" in replaced["content"], replaced
    t2 = [c for c in app.LOG if "TP-2" in c or "TP-9" in c]
    assert t2 == ["book flight TP-201"], t2
    demo.say("   TP-999 was refused by check=, and the model was told the fares it may book")
    demo.say("   it then booked TP-203, and one turn later TP-201: the last request for a business key wins,")
    demo.say(f"   so the airline saw one booking, TP-201. Nothing was booked and cancelled. {it['summary']!r}")


async def undecided(demo: Demo, time_scale: float) -> None:
    demo.say("\n5. A third Porto hotel opens. With three to compare, the model re-reads the list and never decides")
    prompts, calls = len(app.PROMPTS), len(app.LOG)
    before = itinerary(demo, "T-2")
    demo.sql("INSERT INTO travel.hotels VALUES ('H-CEDOFEITA', 'OPO', 14000, 4)")
    await demo.until(
        lambda: len(app.PROMPTS) - prompts == app.MAX_TURNS - 1, "the model to use its turns", timeout=WAIT
    )
    await settled(time_scale)
    await demo.until(lambda: demo.client.describe("trip_plan", "T-2").status == "live", "T-2 to be live", timeout=WAIT)
    assert len(app.PROMPTS) - prompts == app.MAX_TURNS - 1  # The read replayed; every later turn re-read hotels.
    last = app.PROMPTS[-1]["messages"]
    assert {b["name"] for m in last[3:] if m["role"] == "assistant" for b in m["content"]} == {"hotels"}
    assert itinerary(demo, "T-2") == before
    assert booked("T-2") == [("flight", "TP-201"), ("hotel", "H-RIBEIRA")] and app.LOG[calls:] == []
    assert len(mails("T-2")) == 1
    demo.say(f"   after {app.MAX_TURNS} turns the run decided nothing, and what the case last decided stands:")
    demo.say("   the bookings stand, the itinerary is unchanged, nothing is mailed, and the case is live")


async def cancelled(demo: Demo, time_scale: float) -> None:
    demo.say("\n6. Ana cancels T-1")
    prompts, calls = len(app.PROMPTS), len(app.LOG)
    demo.sql("UPDATE travel.trips SET status = 'cancelled' WHERE trip_id = 'T-1'")
    await demo.until(lambda: not booked("T-1"), "T-1's bookings to be cancelled", timeout=WAIT)
    await settled(time_scale)
    assert sorted(app.LOG[calls:]) == ["cancel flight TP-105", "cancel hotel H-BAIXA"], app.LOG[calls:]
    assert len(app.PROMPTS) == prompts and len(mails("T-1")) == 3
    assert booked("T-2") == [("flight", "TP-201"), ("hotel", "H-RIBEIRA")]
    demo.say(
        f"   the trip left the open trips, its case ended, and the engine compensated every leg: {app.LOG[calls:]}"
    )
    demo.say("   no model was asked. The mails stay sent, and Ben's trip is untouched")


if __name__ == "__main__":
    main(run)
