"""The trip saga, live: a cancelled trip is cancelled everywhere, a new hotel
replaces the old one, a departed trip stays booked, and a sold-out car unwinds
the rest.

    python -m examples.workflows.trip_booking.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.harness import Demo, main, running_demo
from examples.workflows.trip_booking import app

SETUP = """
CREATE SCHEMA travel;
CREATE TABLE travel.trips (trip_id text, traveller_id text, flight text, hotel text, car text,
                           departs_at timestamptz, status text);
CREATE VIEW travel.booked_trips AS
    SELECT trip_id, traveller_id, flight, hotel, car, departs_at FROM travel.trips WHERE status = 'booked';
-- A temporal filter: a trip's row appears here once its departure time has passed.
CREATE VIEW travel.departed_trips AS
    SELECT trip_id, departs_at FROM travel.trips WHERE mz_now() >= departs_at;
"""

# Each booking waits for the one before it, so a trip takes a few rounds of the runtime.
WAIT = 300.0


def book(demo: Demo, trip: str, traveller: str, flight: str, hotel: str, car: str, departs_in: float) -> None:
    demo.sql(
        "INSERT INTO travel.trips VALUES (%s, %s, %s, %s, %s, now() + %s * INTERVAL '1 second', 'booked')",
        [trip, traveller, flight, hotel, car, departs_in],
    )


def booked(trip: str) -> dict[str, str]:
    """What the providers hold for `trip`: kind -> confirmation, less what was cancelled."""
    gone = {c["confirmation"] for c in app.CANCELLED}
    return {args["kind"]: ref for ref, args in app.BOOKED.values() if args["trip_id"] == trip and ref not in gone}


def cancelled(trip: str) -> list[tuple[str, str]]:
    return [(c["kind"], c["confirmation"]) for c in app.CANCELLED if c["trip_id"] == trip]


def mails(trip: str) -> list[str]:
    return [m["itinerary"] for m in app.MAILS if m["trip_id"] == trip]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.SOLD_OUT.clear()
    app.BOOKED.clear()
    app.CANCELLED.clear()
    app.MAILS.clear()
    year = 365 * 24 * 3600
    async with running_demo("trip_booking", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. Ada books a trip, then cancels it: every booking is cancelled, with no code")
        book(demo, "T-1", "ada", "BA117", "Hotel Adlon", "compact", year)
        await demo.until(lambda: mails("T-1"), "Ada's itinerary", timeout=WAIT)
        refs = booked("T-1")
        assert list(refs) == ["flight", "hotel", "car"], refs
        demo.say(f"   booked in order, and mailed: {mails('T-1')[0]}")
        demo.sql("UPDATE travel.trips SET status = 'cancelled' WHERE trip_id = 'T-1'")
        await demo.until(lambda: len(cancelled("T-1")) == 3, "the cancellations", timeout=WAIT)
        assert cancelled("T-1") == [("car", refs["car"]), ("hotel", refs["hotel"]), ("flight", refs["flight"])]
        assert mails("T-1") == [mails("T-1")[0]]
        demo.say(f"   the trip's row left: cancelled {cancelled('T-1')}, newest first; the mail stays sent")

        demo.say("\n2. Ben changes his hotel: the new one is booked, then the old one cancelled")
        book(demo, "T-2", "ben", "LH400", "Hotel Adlon", "estate", year)
        await demo.until(lambda: mails("T-2"), "Ben's itinerary", timeout=WAIT)
        before = booked("T-2")
        demo.sql("UPDATE travel.trips SET hotel = 'Hotel Bristol' WHERE trip_id = 'T-2'")
        await demo.until(lambda: len(mails("T-2")) == 2 and cancelled("T-2"), "the hotel change", timeout=WAIT)
        after = booked("T-2")
        assert cancelled("T-2") == [("hotel", before["hotel"])], cancelled("T-2")
        assert after["flight"] == before["flight"] and after["car"] == before["car"]
        assert after["hotel"] != before["hotel"]
        assert [a["item"] for _, a in app.BOOKED.values() if a["trip_id"] == "T-2" and a["kind"] == "hotel"] == [
            "Hotel Adlon",
            "Hotel Bristol",
        ]
        demo.say(f"   cancelled hotel {before['hotel']}, booked {after['hotel']}; flight and car untouched")
        demo.say(f"   mailed the new itinerary: {mails('T-2')[1]}")

        demo.say("\n3. Cy's trip departs: the bookings become permanent")
        book(demo, "T-3", "cy", "AF1234", "Hotel Lutetia", "compact", 20 / time_scale)
        res = await demo.until(lambda: demo.client.result("trip", "T-3"), "the departure", timeout=WAIT)
        assert res.status == "done" and res.output == booked("T-3"), res
        demo.say(f"   departed: the case ended with {res.output}")
        demo.sql("UPDATE travel.trips SET status = 'cancelled' WHERE trip_id = 'T-3'")
        await demo.until(lambda: not demo.query("SELECT 1 FROM travel.booked_trips WHERE trip_id = 'T-3'"), "row")
        await asyncio.sleep(2)
        assert cancelled("T-3") == []
        demo.say("   a cancellation after departure cancels nothing: ctx.end committed every booking")

        demo.say("\n4. Dee's car is sold out: the saga unwinds the flight and the hotel")
        app.SOLD_OUT.add("convertible")
        book(demo, "T-4", "dee", "KL1001", "Hotel Okura", "convertible", year)
        res = await demo.until(lambda: demo.client.result("trip", "T-4"), "Dee's trip to end", timeout=WAIT)
        refs = booked("T-4") | dict(cancelled("T-4"))
        assert cancelled("T-4") == [("hotel", refs["hotel"]), ("flight", refs["flight"])], cancelled("T-4")
        assert booked("T-4") == {} and "car" not in refs
        assert res.status == "done" and "not_booked" in res.output, res
        await demo.until(lambda: mails("T-4"), "the apology")
        assert mails("T-4") == ["not booked"]
        demo.say(f"   the car provider refused; ctx.undo() cancelled {cancelled('T-4')}, and Dee was told")

        demo.say(f"\nbookings made: {len(app.BOOKED)}; cancelled: {len(app.CANCELLED)}; mails: {len(app.MAILS)}")


if __name__ == "__main__":
    main(run)
