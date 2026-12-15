"""A defective roll splits, recombines and reaches outbound shipments through multiple paths."""

import asyncio

from examples.agents import provider
from examples.agents.quality.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.findings (case_id text, lot text, report text)")
    db.execute("CREATE TABLE app.releases (case_id text)")
    db.execute("""
        CREATE VIEW app.open_cases AS
        SELECT DISTINCT * FROM app.findings f
        WHERE NOT EXISTS (SELECT 1 FROM app.releases r WHERE r.case_id = f.case_id)
    """)
    db.execute("CREATE INDEX case_idx ON app.open_cases (case_id)")
    db.execute("CREATE TABLE app.consumption (input_lot text, output_lot text)")
    db.execute("CREATE TABLE app.packing (lot text, shipment text)")
    # UNION deduplicates converging paths for one case. Keep the case identity
    # until the final projection so another open case still blocks dispatch.
    db.execute("""
        CREATE VIEW app.exposure AS
        WITH MUTUALLY RECURSIVE
            affected (case_id text, lot text) AS (
                SELECT case_id, lot FROM app.open_cases
                UNION
                SELECT a.case_id, c.output_lot
                FROM affected a JOIN app.consumption c ON a.lot = c.input_lot
            )
        SELECT DISTINCT case_id, shipment FROM affected JOIN app.packing USING (lot)
    """)
    db.execute("CREATE INDEX exposure_idx ON app.exposure (case_id, shipment)")
    db.execute("CREATE VIEW app.exposed AS SELECT DISTINCT shipment FROM app.exposure")
    db.execute("CREATE INDEX shipment_idx ON app.exposed (shipment)")
    db.execute("CREATE TABLE app.lab_reports (lot text, revision int, signed bool, findings text)")
    db.execute("""
        CREATE VIEW app.latest_tests AS
        SELECT DISTINCT ON (lot) lot, signed, findings FROM app.lab_reports ORDER BY lot, revision DESC
    """)
    db.execute("CREATE INDEX lab_idx ON app.latest_tests (lot)")
    db.execute("""
        INSERT INTO app.consumption VALUES
            ('R1', 'A'), ('R1', 'B'), ('A', 'PACK1'), ('B', 'PACK1'), ('B', 'PACK2'), ('R2', 'PACK2')
    """)
    db.execute("INSERT INTO app.packing VALUES ('PACK1','S1'), ('PACK2','S2'), ('PACK3','S3')")
    db.execute("INSERT INTO app.lab_reports VALUES ('R1', 1, false, 'Testing incoming liner')")
    db.execute("""
        INSERT INTO app.findings VALUES
            ('Q1', 'R1', 'Carton liner peeling at folded corners. Press operator suspects a worn roller.')
    """)


async def main():
    async with sandbox(app, setup) as demo:

        def holds():
            return dict(
                demo.rows("""
                SELECT subkey, operation FROM confirmed WHERE action='block' AND target IS NOT NULL
            """)
            )

        def calls():
            return demo.rows("SELECT count(*) FROM answer_heads")[0][0]

        initial = await demo.outputs()
        assert initial["investigate:Q1"]["team"] == "inspection"
        first = holds()
        assert set(first) == {"S1", "S2"}
        before = calls()
        demo.db.execute("INSERT INTO app.lab_reports VALUES ('R1', 2, false, 'Second reading under review')")
        await demo.expect(initial)
        assert calls() == before
        print("Two paths reach S1. One block. Draft results do not rerun the investigation.")

        demo.db.execute("""
            INSERT INTO app.lab_reports VALUES
                ('R1', 3, true, 'Bond failure confirmed on incoming supplier liner before conversion. Press ruled out.')
        """)
        assigned = (await demo.outputs())["investigate:Q1"]
        assert assigned["team"] == "supplier_quality" and holds() == first
        assert calls() == before + 1
        print(assigned["rationale"])

        demo.db.execute("INSERT INTO app.consumption VALUES ('A','PACK3')")
        await demo.outputs()
        assert set(holds()) == {"S1", "S2", "S3"} and calls() == before + 1
        print("Late production evidence adds S3 without reinterpreting the defect.")

        demo.db.execute("INSERT INTO app.findings VALUES ('Q2','R2','Ink rubs off outer cartons during packing.')")
        await demo.outputs()
        assert demo.rows("SELECT case_id FROM app.exposure WHERE shipment = 'S2' ORDER BY case_id") == [
            ("Q1",),
            ("Q2",),
        ]
        demo.db.execute("INSERT INTO app.releases VALUES ('Q1')")
        await demo.outputs()
        assert holds() == {"S2": first["S2"]}
        print("The Q1 release clears S1 and S3. Q2 keeps the original block on S2.")

        demo.db.execute("INSERT INTO app.releases VALUES ('Q2')")
        await demo.expect(
            {"lab:R1": "Bond failure confirmed on incoming supplier liner before conversion. Press ruled out."}
        )
        assert not holds()
        assert not demo.rows("SELECT * FROM confirmed WHERE target IS NOT NULL")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
