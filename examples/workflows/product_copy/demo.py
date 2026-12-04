"""The storefront copy story, live: a spec change rewrites the copy in place, a
price change costs nothing, a reverted spec reuses the model's answer, and a
discontinued product's copy comes down.

    python -m examples.workflows.product_copy.demo [--keep]
"""

from __future__ import annotations

import asyncio

from examples.harness import Demo, main, running_demo
from examples.workflows.product_copy import app

SETUP = """
CREATE SCHEMA catalog;
CREATE TABLE catalog.products (sku text, brand text, name text, specs text, price_cents int, status text);
CREATE TABLE catalog.brand_voice (brand text, voice text);
CREATE VIEW catalog.listed_products AS SELECT sku, brand FROM catalog.products WHERE status = 'active';
INSERT INTO catalog.brand_voice VALUES ('north', 'plain and exact'), ('kite', 'playful, short sentences');
"""


WAIT = 120.0  # A loaded machine is slow to turn the runtime's rounds.


def calls(sku: str) -> list[str]:
    return [what for what, s in app.CALLS if s == sku]


def asked(containing: str) -> int:
    return sum(1 for p in app.PROMPTS if containing in p)


def kite_runs(demo: Demo) -> int:
    return demo.query("SELECT count(*) FROM runs WHERE workflow = 'product_copy' AND case_id = 'KT-9'")[0][0]


async def run(*, keep: bool = False, quiet: bool = False, time_scale: float = 1.0) -> None:
    app.STOREFRONT.clear()
    app.CALLS.clear()
    app.PROMPTS.clear()
    async with running_demo("product_copy", app.ENDPOINT, SETUP, keep=keep, quiet=quiet, time_scale=time_scale) as demo:
        demo.say("\n1. Two products are listed: the model writes copy in each brand's voice")
        demo.sql(
            "INSERT INTO catalog.products VALUES "
            "('JKT-1', 'north', 'Ridge Shell', 'waterproof to 20,000 mm; 410 g; two chest pockets', 24900, 'active'), "
            "('KT-9', 'kite', 'Sky Dart', 'ripstop nylon; 1.2 m span; flies in light wind', 3900, 'active')"
        )
        await demo.until(lambda: "JKT-1" in app.STOREFRONT and "KT-9" in app.STOREFRONT, "both pages", timeout=WAIT)
        assert calls("JKT-1") == ["publish"] and calls("KT-9") == ["publish"]
        assert app.STOREFRONT["KT-9"]["headline"] == "Meet Sky Dart!"
        demo.say(f"   JKT-1: {app.STOREFRONT['JKT-1']['headline']!r}: {app.STOREFRONT['JKT-1']['body']}")
        demo.say(f"   KT-9:  {app.STOREFRONT['KT-9']['headline']!r}: {app.STOREFRONT['KT-9']['body']}")

        demo.say("\n2. The jacket's specs change: the model is asked again, and the page is edited in place")
        demo.sql(
            "UPDATE catalog.products SET specs = 'waterproof to 28,000 mm; 380 g; two chest pockets' "
            "WHERE sku = 'JKT-1'"
        )
        await demo.until(lambda: calls("JKT-1") == ["publish", "edit"], "the edit", timeout=WAIT)
        assert "28,000 mm" in app.STOREFRONT["JKT-1"]["body"] and asked("Ridge Shell") == 2
        demo.say(f"   storefront calls for JKT-1: {calls('JKT-1')}; now: {app.STOREFRONT['JKT-1']['body']}")

        demo.say("\n3. The kite goes on sale: the price is not read, so nothing runs")
        prompts = len(app.PROMPTS)
        runs = kite_runs(demo)
        demo.sql("UPDATE catalog.products SET price_cents = 2900 WHERE sku = 'KT-9'")
        await demo.until(
            lambda: demo.query("SELECT 1 FROM catalog.products WHERE price_cents = 2900"), "the sale", timeout=WAIT
        )
        await asyncio.sleep(2)
        assert kite_runs(demo) == runs
        assert len(app.PROMPTS) == prompts and calls("KT-9") == ["publish"]
        demo.say("   no run, no model call, no storefront call")

        demo.say("\n4. The jacket's spec change is reverted: the copy goes back, with no new model call")
        demo.sql(
            "UPDATE catalog.products SET specs = 'waterproof to 20,000 mm; 410 g; two chest pockets' "
            "WHERE sku = 'JKT-1'"
        )
        await demo.until(lambda: calls("JKT-1") == ["publish", "edit", "edit"], "the second edit", timeout=WAIT)
        assert "20,000 mm" in app.STOREFRONT["JKT-1"]["body"] and asked("Ridge Shell") == 2
        demo.say("   the prompt matched one already answered: the recorded answer was reused, and the page edited")

        demo.say("\n5. The kite is discontinued: its page comes down")
        demo.sql("UPDATE catalog.products SET status = 'discontinued' WHERE sku = 'KT-9'")
        await demo.until(lambda: "KT-9" not in app.STOREFRONT, "the unpublish", timeout=WAIT)
        assert calls("KT-9") == ["publish", "unpublish"] and "JKT-1" in app.STOREFRONT
        demo.say(f"   storefront calls for KT-9: {calls('KT-9')}")

        demo.say(f"\nmodel calls paid for: {len(app.PROMPTS)}; storefront calls: {len(app.CALLS)}")


if __name__ == "__main__":
    main(run)
