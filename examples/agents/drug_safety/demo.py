"""Filings stand while later evidence amends them. A deadline files a case the model cannot assess."""

import asyncio

from examples.agents import provider
from examples.agents.drug_safety.app import app
from examples.sandbox import sandbox


def setup(db):
    # A data lock freezes the narrative that one conclusion is based on. Rows are never updated.
    db.execute("""
        CREATE TABLE app.locks (
            case_id text, lock_number int, narrative text, duplicate_of text, deadline_ms bigint
        )
    """)
    db.execute("""
        CREATE VIEW app.numbered AS
        SELECT case_id || '/' || lock_number::text AS lock, * FROM app.locks
    """)
    db.execute("CREATE VIEW app.cases AS SELECT DISTINCT case_id FROM app.locks")
    db.execute("CREATE INDEX case_idx ON app.cases (case_id)")
    db.execute("CREATE VIEW app.lock_narratives AS SELECT lock, narrative FROM app.numbered WHERE duplicate_of IS NULL")
    db.execute("CREATE INDEX narrative_idx ON app.lock_narratives (lock)")
    db.execute("""
        CREATE VIEW app.overdue AS
        SELECT lock FROM app.numbered WHERE duplicate_of IS NULL AND mz_now() >= deadline_ms
    """)
    db.execute("""
        CREATE VIEW app.assessed AS
        SELECT row_key AS lock,
               CASE WHEN (value ->> 'serious')::bool AND (value ->> 'unexpected')::bool
                         AND (value ->> 'related')::bool THEN value ->> 'event' END AS event
        FROM mw.workflow_outputs WHERE workflow = 'assess'
    """)
    # A lock reaches one conclusion at a time. An assessment outranks the deadline until one is final.
    # A lock settled by its deadline gets one more entry: its late assessment, or word of a newer lock.
    db.execute("""
        CREATE VIEW app.conclusions AS
        SELECT lock, 'assessed' AS basis, event FROM app.assessed
        UNION ALL
        SELECT lock, 'deadline', 'unassessed' FROM app.overdue
        WHERE lock NOT IN (SELECT lock FROM app.assessed)
        UNION ALL
        SELECT lock, 'duplicate of ' || duplicate_of, NULL FROM app.numbered WHERE duplicate_of IS NOT NULL
        UNION ALL
        SELECT n.lock || '/late', CASE WHEN a.lock IS NULL THEN 'superseded' ELSE 'assessed late' END, a.event
        FROM app.numbered n
        JOIN mw.final_outputs f ON f.workflow = 'conclude' AND f.row_key = n.lock
        LEFT JOIN app.assessed a ON a.lock = n.lock
        LEFT JOIN app.numbered newer ON newer.case_id = n.case_id AND newer.lock_number = n.lock_number + 1
        WHERE f.value ->> 'basis' = 'deadline' AND (a.lock IS NOT NULL OR newer.lock IS NOT NULL)
    """)
    db.execute("CREATE INDEX conclusion_idx ON app.conclusions (lock)")


FILED = """
    SELECT subkey, target::jsonb ->> 'kind', target::jsonb ->> 'event', target::jsonb ->> 'amends'
    FROM operation_history WHERE action = 'submit' ORDER BY subkey
"""
CONCLUDED = "SELECT count(*) FROM final_outputs WHERE workflow = 'conclude'"


async def main():
    # A slow model call occupies its worker. A second worker lets a deadline filing go out meanwhile.
    async with sandbox(app, setup, workers=2) as demo:

        def lock(case_id, number, narrative=None, *, duplicate_of=None, due_in_ms=86_400_000):
            demo.db.execute(
                """
                INSERT INTO app.locks
                SELECT %s, %s, %s, %s, (extract(epoch FROM now()) * 1000)::bigint + %s
                """,
                (case_id, number, narrative, duplicate_of, due_in_ms),
            )

        lock("A", 1, "Patient admitted with acute liver failure nine days after the first dose.")
        filed = [("A/1", "initial", "liver_failure", None)]
        await demo.until(FILED, filed)
        print("Case A is reportable and filed.")

        lock("A", 2, "Acute liver failure nine days after the first dose. Bilirubin values attached.")
        await demo.until(CONCLUDED, [(2,)])
        await demo.outputs()
        await demo.until(FILED, filed)
        print("New detail, same conclusion. Nothing is sent.")

        lock("A", 3, "Liver failure. Serology confirms viral hepatitis contracted before the first dose.")
        filed.append(("A/2", "nullification", None, "REG-A/1"))
        await demo.until(FILED, filed)
        print("Another cause is established. One nullification cites the original, which still stands.")

        lock("B", 1, "illegible scan", due_in_ms=4000)
        filed.append(("B/1", "initial", "unassessed", None))
        await demo.until(FILED, filed)
        lock("B", 2, "Anaphylaxis within minutes of the second dose.")
        filed.append(("B/2", "amendment", "anaphylaxis", "REG-B/1"))
        await demo.until(FILED, filed)
        print("The model cannot assess case B, so the deadline files it. Better evidence amends it.")

        lock("C", 1, "Acute liver failure nine days after first dose, reported by the pharmacist.")
        filed.append(("C/1", "initial", "liver_failure", None))
        await demo.until(FILED, filed)
        lock("C", 2, duplicate_of="A")
        filed.append(("C/2", "nullification", None, "REG-C/1"))
        await demo.until(FILED, filed)
        print("Case C turns out to be case A again. Its filing is nullified once.")

        lock("D", 1, "Cardiac arrest during infusion. The scan needs enhancement.", due_in_ms=2000)
        filed.append(("D/1", "initial", "unassessed", None))
        await demo.until(FILED, filed)
        filed.append(("D/2", "amendment", "cardiac_arrest", "REG-D/1"))
        await demo.until(FILED, filed)
        print("The assessment of case D takes too long. The deadline files it and the late answer amends it.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
