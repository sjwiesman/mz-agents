"""Two rings merge through a new claim, then split as the evidence behind their links is corrected."""

import asyncio

from examples.agents import provider
from examples.agents.fraud_ring.app import app
from examples.sandbox import sandbox


def components(db, name, edges):
    """Label every claim with the smallest claim it can reach."""
    db.execute(f"""
        CREATE VIEW app.{name} AS
        WITH MUTUALLY RECURSIVE
            edges (a text, b text) AS (
                SELECT first, second FROM {edges} UNION SELECT second, first FROM {edges}
            ),
            labels (claim text, ring text) AS (
                SELECT claim, min(ring) FROM (
                    SELECT a AS claim, a AS ring FROM edges
                    UNION ALL
                    SELECT e.b, l.ring FROM labels l JOIN edges e ON l.claim = e.a
                ) reached GROUP BY claim
            )
        SELECT claim, ring FROM labels
        WHERE ring IN (SELECT ring FROM labels GROUP BY ring HAVING count(*) >= 3)
    """)


def setup(db):
    db.execute("CREATE TABLE app.claims (claim text, statement text, amount_cents bigint)")
    db.execute("CREATE TABLE app.contacts (claim text, contact text)")
    db.execute("CREATE TABLE app.registry (contact text, revision bigint, detail text)")
    db.execute("""
        CREATE VIEW app.contact_details AS
        SELECT DISTINCT ON (contact) * FROM app.registry ORDER BY contact, revision DESC
    """)
    # Only claims with something in common are worth a model call.
    db.execute("""
        CREATE VIEW app.pairs AS
        SELECT x.claim || '|' || y.claim AS pair, x.claim AS first, y.claim AS second,
               a.statement AS first_statement, b.statement AS second_statement,
               string_agg(d.contact || ': ' || d.detail, '; ' ORDER BY d.contact) AS shared,
               sum(d.revision)::bigint AS revision
        FROM app.contacts x
        JOIN app.contacts y ON x.contact = y.contact AND x.claim < y.claim
        JOIN app.contact_details d ON d.contact = x.contact
        JOIN app.claims a ON a.claim = x.claim
        JOIN app.claims b ON b.claim = y.claim
        GROUP BY x.claim, y.claim, a.statement, b.statement
    """)
    db.execute("CREATE INDEX pair_idx ON app.pairs (pair)")

    # A known link stands while the model reconsiders it. Using live outputs here would release
    # every hold in the ring for as long as one pair is being asked about again.
    db.execute("""
        CREATE VIEW app.known_links AS
        SELECT p.first, p.second FROM app.pairs p
        JOIN mw.decision_status s ON s.workflow = 'compare' AND s.row_key = p.pair
        WHERE (s.last_value ->> 'related')::bool
    """)
    # For payment, only a valid finding on the current evidence rules a link out.
    db.execute("""
        CREATE VIEW app.possible_links AS
        SELECT p.first, p.second FROM app.pairs p
        WHERE NOT EXISTS (
            SELECT 1 FROM mw.decision_status s
            WHERE s.workflow = 'compare' AND s.row_key = p.pair AND s.valid
              AND NOT (s.last_value ->> 'related')::bool
              AND (s.last_value ->> 'revision')::bigint = p.revision
        )
    """)
    components(db, "known_rings", "app.known_links")
    components(db, "possible_rings", "app.possible_links")

    db.execute("CREATE VIEW app.suspects AS SELECT claim FROM app.known_rings")
    db.execute("CREATE INDEX suspect_idx ON app.suspects (claim)")
    db.execute("""
        CREATE VIEW app.rings AS
        SELECT r.ring, jsonb_agg(r.claim ORDER BY r.claim) AS claims, sum(c.amount_cents)::bigint AS total_cents
        FROM app.known_rings r JOIN app.claims c USING (claim) GROUP BY r.ring
    """)
    db.execute("CREATE INDEX ring_idx ON app.rings (ring)")
    db.execute("""
        CREATE VIEW app.ring_statements AS
        SELECT r.ring || '/' || r.claim AS member, c.statement
        FROM app.known_rings r JOIN app.claims c USING (claim)
    """)
    db.execute("CREATE INDEX statement_idx ON app.ring_statements (member)")
    db.execute("""
        CREATE VIEW app.payable AS
        SELECT claim, amount_cents FROM app.claims c
        WHERE NOT EXISTS (SELECT 1 FROM app.possible_rings r WHERE r.claim = c.claim)
    """)
    db.execute("CREATE INDEX payable_idx ON app.payable (claim)")

    db.execute("""
        INSERT INTO app.registry VALUES
            ('phone-1', 1, 'private mobile, one owner since 2019'),
            ('phone-2', 1, 'private mobile, one owner since 2021'),
            ('phone-3', 1, 'private mobile, one owner since 2018'),
            ('phone-4', 1, 'private mobile, one owner since 2020'),
            ('phone-5', 1, 'private mobile, one owner since 2022'),
            ('phone-6', 1, 'private mobile, one owner since 2017'),
            ('garage-1', 1, 'public franchise garage')
    """)
    db.execute("""
        INSERT INTO app.contacts VALUES
            ('C1','phone-1'), ('C2','phone-1'), ('C2','phone-2'), ('C3','phone-2'),
            ('C4','phone-3'), ('C5','phone-3'), ('C5','phone-4'), ('C6','phone-4'),
            ('C1','garage-1'), ('C7','garage-1')
    """)
    db.execute("""
        INSERT INTO app.claims
        SELECT 'C' || n::text, 'Rear-ended at low speed near junction ' || n::text, 100000 * n
        FROM generate_series(1, 7) AS n
    """)


HOLDS = """
    SELECT string_agg(subkey, ',' ORDER BY subkey) FROM confirmed WHERE action = 'hold_payout' AND target IS NOT NULL
"""
CASES = """
    SELECT subkey, target::jsonb -> 'claims' FROM confirmed
    WHERE action = 'open_case' AND target IS NOT NULL ORDER BY subkey
"""
UNSETTLED = "SELECT row_key FROM decision_status WHERE workflow = 'compare' AND NOT valid"
PAID = "SELECT string_agg(subkey, ',' ORDER BY subkey) FROM operation_history WHERE action = 'pay'"


async def main():
    async with sandbox(app, setup, workers=2) as demo:

        def operations():
            return dict(demo.rows("SELECT subkey, operation FROM confirmed WHERE action = 'hold_payout'"))

        async def check(holds, cases, paid):
            await demo.until(HOLDS, [(holds,)])
            await demo.until(CASES, cases)
            await demo.until(PAID, [(paid,)])

        first, second = ("C1", ["C1", "C2", "C3"]), ("C4", ["C4", "C5", "C6"])
        await check("C1,C2,C3,C4,C5,C6", [first, second], "C7")
        original = operations()
        print("Two rings held. C7 shares only a garage with C1 and is paid.")

        # Contacts load before the claim, so the claim is linked from the moment it exists.
        demo.db.execute("INSERT INTO app.contacts VALUES ('C8','phone-5'), ('C3','phone-5')")
        demo.db.execute("INSERT INTO app.contacts VALUES ('C8','phone-6'), ('C4','phone-6')")
        await check("C1,C2,C3,C4,C5,C6", [first, second], "C7")
        demo.db.execute("INSERT INTO app.claims VALUES ('C8', 'Side impact in a car park', 800000)")
        merged = ["C1", "C2", "C3", "C4", "C5", "C6", "C8"]
        await check("C1,C2,C3,C4,C5,C6,C8", [("C1", merged)], "C7")
        assert {k: v for k, v in operations().items() if k != "C8"} == original
        print("C8 ties the rings together. One case remains and no existing hold moved.")

        demo.db.execute("INSERT INTO app.registry VALUES ('phone-6', 2, 'reassigned to a new owner in March')")
        await check("C1,C2,C3,C4,C5,C6,C8", [("C1", ["C1", "C2", "C3", "C8"]), second], "C7")
        assert {k: v for k, v in operations().items() if k != "C8"} == original
        print("One link is disproved. The case splits in two and every hold stays put.")

        demo.db.execute("INSERT INTO app.registry VALUES ('phone-2', 2, '???')")
        await demo.until(UNSETTLED, [("C2|C3",)])
        await demo.outputs(invalid=("compare:C2|C3",))
        await check("C1,C2,C3,C4,C5,C6,C8", [("C1", ["C1", "C2", "C3", "C8"]), second], "C7")
        print("The model cannot judge a revised link. The earlier finding keeps its holds and nothing is paid.")

        demo.db.execute("INSERT INTO app.registry VALUES ('phone-2', 3, 'reassigned to a new owner in May')")
        await check("C4,C5,C6", [second], "C1,C2,C3,C7,C8")
        print("A second link falls. Neither half is a ring, so exactly those claims are released and paid.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
