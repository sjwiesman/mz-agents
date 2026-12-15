"""A customer needs a replacement by Thursday. Stock changes while they read the offer."""

import asyncio

from examples.agents import provider
from examples.agents.support.app import app
from examples.sandbox import sandbox


def setup(db):
    db.execute("CREATE TABLE app.orders (order_id text, sku text, region text)")
    db.execute("CREATE TABLE app.chats (conversation text, order_id text)")
    db.execute("CREATE TABLE app.resolved (conversation text)")
    db.execute("""
        CREATE VIEW app.open_conversations AS
        SELECT c.conversation, c.order_id, o.sku FROM app.chats c JOIN app.orders o USING (order_id)
        WHERE NOT EXISTS (SELECT 1 FROM app.resolved r WHERE r.conversation = c.conversation)
    """)
    db.execute("CREATE INDEX conversation_idx ON app.open_conversations (conversation)")
    db.execute("CREATE TABLE app.chat_messages (conversation text, position int, body text)")
    db.execute("""
        CREATE VIEW app.messages AS
        SELECT conversation || '/' || position AS message_id, * FROM app.chat_messages
    """)
    db.execute("CREATE INDEX message_idx ON app.messages (message_id)")
    # The warehouse feed counts units this desk can promise. Its holds are not deducted.
    db.execute("CREATE TABLE app.stock_counts (sku text, warehouse text, revision int, units int)")
    db.execute("CREATE TABLE app.lanes (warehouse text, region text, cost_cents int, arrives text)")
    db.execute("""
        CREATE VIEW app.delivery_options AS
        WITH stock AS (
            SELECT DISTINCT ON (sku, warehouse) sku, warehouse, units
            FROM app.stock_counts ORDER BY sku, warehouse, revision DESC
        ), eligible AS (
            SELECT o.order_id, s.warehouse, l.cost_cents, l.arrives
            FROM app.orders o
            JOIN stock s ON s.sku = o.sku AND s.units > 0
            JOIN app.lanes l ON l.warehouse = s.warehouse AND l.region = o.region
        )
        SELECT order_id || '/' || (row_number() OVER (
                   PARTITION BY order_id ORDER BY cost_cents, warehouse
               ))::text AS position_key, *
        FROM eligible
    """)
    db.execute("CREATE INDEX option_idx ON app.delivery_options (position_key)")
    db.execute("CREATE TABLE app.offer_clicks (conversation text, seq int, fingerprint text)")
    db.execute("""
        CREATE VIEW app.acceptances AS
        SELECT DISTINCT ON (conversation) conversation, fingerprint
        FROM app.offer_clicks ORDER BY conversation, seq DESC
    """)
    db.execute("CREATE INDEX acceptance_idx ON app.acceptances (conversation)")
    db.execute("""
        INSERT INTO app.lanes VALUES
            ('Columbus', 'west', 900, '2026-12-21'),
            ('Dallas', 'west', 1400, '2026-12-17'),
            ('Reno', 'west', 2200, '2026-12-16')
    """)
    db.execute("""
        INSERT INTO app.stock_counts VALUES
            ('TAB-11', 'Columbus', 1, 40), ('TAB-11', 'Dallas', 1, 1), ('TAB-11', 'Reno', 1, 6)
    """)
    db.execute("INSERT INTO app.orders VALUES ('O-5521', 'TAB-11', 'west')")


async def main():
    async with sandbox(app, setup) as demo:

        def calls():
            return demo.rows("SELECT count(*) FROM answer_heads")[0][0]

        def held():
            return demo.rows("""
                SELECT action, kind, operation, target::jsonb->>'warehouse' FROM confirmed
                WHERE target IS NOT NULL ORDER BY action
            """)

        def say(position, body):
            demo.db.execute("INSERT INTO app.chat_messages VALUES ('CH1', %s, %s)", (position, body))

        def click(seq, offer):
            demo.db.execute("INSERT INTO app.offer_clicks VALUES ('CH1', %s, %s)", (seq, offer["fingerprint"]))

        demo.db.execute("INSERT INTO app.chats VALUES ('CH1', 'O-5521')")
        assert (await demo.outputs())["assist:CH1"]["state"] == "listening"
        say(1, "My tablet arrived with a cracked screen. I fly out Friday morning, so I need a new one by Thursday.")
        dallas = (await demo.outputs())["assist:CH1"]
        assert dallas["state"] == "offered" and dallas["need"]["needed_by"] == "2026-12-17"
        assert dallas["terms"]["warehouse"] == "Dallas" and calls() == 1
        print("Columbus is cheaper but arrives Monday. The desk holds the Dallas unit, arriving Thursday.")

        # A cycle count finds the Dallas unit damaged as the customer clicks accept.
        with demo.db.transaction():
            click(1, dallas)
            demo.db.execute("INSERT INTO app.stock_counts VALUES ('TAB-11', 'Dallas', 2, 0)")
        reno = (await demo.outputs())["assist:CH1"]
        assert reno["state"] == "offered" and reno["terms"]["warehouse"] == "Reno"
        [(_, kind, operation, warehouse)] = held()
        assert (kind, warehouse) == ("maintain", "Reno") and calls() == 1
        assert not demo.rows("SELECT * FROM operation_history WHERE action = 'ship'")
        print("The click names the Dallas offer, which no longer exists. Nothing ships. The hold moves to Reno.")

        say(2, "Thanks, let me check with my partner first.")
        await demo.expect({"assist:CH1": reno})
        assert held() == [("reserve", "maintain", operation, "Reno")] and calls() == 2
        print("A pleasantry costs one model call. The offer and the hold stay as they were.")

        click(2, reno)
        confirmed = (await demo.outputs())["assist:CH1"]
        assert confirmed["state"] == "confirmed" and confirmed["fingerprint"] == reno["fingerprint"]
        assert [(a, k, w) for a, k, _, w in held()] == [("reserve", "promote", "Reno"), ("ship", "commit", "Reno")]
        print("The customer accepts the Reno offer. The hold is promoted and the unit ships.")

        demo.db.execute("INSERT INTO app.resolved VALUES ('CH1')")
        await demo.expect({})
        assert [(a, k, w) for a, k, _, w in held()] == [("reserve", "promote", "Reno"), ("ship", "commit", "Reno")]
        assert demo.rows("SELECT count(*) FROM operation_history WHERE action = 'ship'") == [(1,)]
        assert calls() == 2
        print("Closing the chat keeps the shipment. Two model calls for the whole conversation.")


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
