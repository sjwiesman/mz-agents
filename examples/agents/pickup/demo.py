"""A rehearsal runs late, traffic builds, then the school moves pickup."""

import asyncio

from examples.agents import provider
from examples.agents.pickup.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.bulletins (event text, rev int, day text, body text, cancelled bool)")
    db.execute("""
        CREATE VIEW app.notices AS
        SELECT event, day, body AS text FROM (
            SELECT DISTINCT ON (event) * FROM app.bulletins ORDER BY event, rev DESC
        ) latest WHERE NOT cancelled
    """)
    db.execute("CREATE INDEX notice_idx ON app.notices (event)")
    db.execute("CREATE TABLE app.estimates (entrance text, rev int, minutes int)")
    db.execute("""
        CREATE VIEW app.traffic AS
        SELECT DISTINCT ON (entrance) entrance, minutes FROM app.estimates ORDER BY entrance, rev DESC
    """)
    db.execute("CREATE INDEX traffic_idx ON app.traffic (entrance)")
    db.execute("CREATE TABLE app.meetings (day text, starts_at text, ends_at text)")
    db.execute("""
        CREATE VIEW app.calendar AS
        SELECT day, jsonb_agg(jsonb_build_object(
                   'start', day || 'T' || starts_at,
                   'end', day || 'T' || ends_at
               ) ORDER BY starts_at, ends_at) AS meetings
        FROM app.meetings GROUP BY day
    """)
    db.execute("CREATE INDEX calendar_idx ON app.calendar (day)")
    db.execute("INSERT INTO app.estimates VALUES ('gym', 1, 15), ('library', 1, 10)")
    db.execute("""
        INSERT INTO app.meetings VALUES
            ('2027-05-07', '16:00', '16:30'),
            ('2027-05-07', '18:00', '19:00')
    """)


async def main():
    async with sandbox(app, setup) as demo:

        async def check(entrance, leave, arrival, conflict, calls):
            expected = dict(
                event="choir",
                entrance=entrance,
                leave_at=f"2027-05-07T{leave}",
                pickup_at=f"2027-05-07T{arrival}",
                conflict=conflict,
            )
            await demo.expect({"pickup:choir": expected})
            active = dict(demo.rows("SELECT action, target::jsonb FROM confirmed WHERE target IS NOT NULL"))
            assert active == {"mark_calendar": expected, **({"flag_conflict": "choir"} if conflict else {})}
            assert demo.rows("SELECT count(*) FROM answer_heads") == [(calls,)]

        demo.db.execute("""
            INSERT INTO app.bulletins VALUES ('choir', 1, '2027-05-07',
                'Choir rehearsal is running late. Instead of 4 pm, collect singers at 5 pm by the gym doors.', false)
        """)
        await check("gym", "16:40", "17:00", False, 1)

        demo.db.execute("INSERT INTO app.estimates VALUES ('gym', 2, 35)")
        await check("gym", "16:20", "17:00", True, 1)
        print("Traffic now requires leaving before the meeting ends at 4:30. No new model call.")

        demo.db.execute("""
            INSERT INTO app.bulletins VALUES ('choir', 2, '2027-05-07',
                'The gym is closed for repairs. Meet the choir outside the library at 5:15 pm instead.', false)
        """)
        await check("library", "17:00", "17:15", False, 2)
        proof = demo.rows("SELECT eid FROM latest")
        demo.db.execute("INSERT INTO app.estimates VALUES ('gym', 3, 45)")
        await check("library", "17:00", "17:15", False, 2)
        assert demo.rows("SELECT eid FROM latest") == proof
        print("The library route works. Traffic at the gym no longer matters.")

        demo.db.execute("INSERT INTO app.bulletins VALUES ('choir', 3, '2027-05-07', '', true)")
        await demo.expect({})
        assert not demo.rows("SELECT * FROM confirmed WHERE target IS NOT NULL")
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(2,)]


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
