"""Storefront copy: a model writes each listed product's copy, kept in step with its specs.

    cases: listed_products (a product leaves when it is discontinued)
    body:  read name + specs + brand voice  ->  observable write_copy (the model)  ->  maintain publish

Each listed product is a case. The body asks a model (a stand-in "Claude"
here) for a headline and a paragraph in the brand's voice, and publishes them.

Why the copy is maintained. Ask of the effect: if the reason for this goes
away, should it be taken back? The reason for the copy is the product as it
is listed now. When it is discontinued, its copy should come down. When its
specs change, the copy should say the new thing. So the copy is a picture of
current data: `publish` is maintained, declares `unpublish` as its `undo=`,
and `edit` as its `update=`:

- A spec change re-runs the body. The prompt is new, so the model is asked
  again, and the body maintains the same business key (the SKU) with new copy.
  The engine calls `edit` with the new copy: the page is edited in place, not
  taken down and put back.
- The product is discontinued: its row leaves the cases view, and the engine
  calls `unpublish`.

What re-runs the body, and what asks the model, is decided by what the body
reads. It reads only the product's `name` and `specs` and the brand's voice,
with `fields=`, so a price change re-runs nothing and costs nothing. The
model's answer is recorded per (observable, version, prompt), so a spec that changes
back to what it was edits the copy back without asking the model again.

The observable's `version` names the model and prompt template. To move to a new
model, change the observable body and bump `version` (say to "fake-2"), and deploy
the endpoint under a new `code_version`. Each live case re-runs on the new
code, its recorded answer no longer matches, the model is asked again, and the
copy is edited in place. With two code versions served side by side,
`Client.rollout` moves the cases over, after a `plan=True` preview.
"""

from __future__ import annotations

import re
from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Workflow, action, observable, view


class Listed(BaseModel):
    brand: str


class Product(BaseModel):
    name: str
    specs: str
    price_cents: int  # In the row, but never read here: a price change asks for nothing.


class Voice(BaseModel):
    voice: str


class Copy(BaseModel):
    headline: str
    body: str


class Listing(BaseModel):
    sku: str
    headline: str
    body: str


listed = view("catalog.listed_products", key="sku", row=Listed)
products = view("catalog.products", key="sku", row=Product)
voices = view("catalog.brand_voice", key="brand", row=Voice)

wf = Workflow("product_copy", cases=listed, grace=timedelta(0))

# Stand-ins for the storefront and the model, so the demo can inspect them.
STOREFRONT: dict[str, dict] = {}  # sku -> the live copy
CALLS: list[tuple[str, str]] = []  # (action, sku), in the order the storefront saw them
PROMPTS: list[str] = []  # Every prompt the model was asked, so the demo can count what was paid for.


def fact(label: str, prompt: str) -> str:
    """The rest of the prompt line that starts with `label:`."""
    m = re.search(rf"{label}: (.*)", prompt)
    assert m is not None, f"the prompt names no {label}"
    return m.group(1)


def llm(prompt: str) -> Copy:
    """A stand-in model: writes from the facts in the prompt, in the voice it names."""
    PROMPTS.append(prompt)
    name = fact("Product", prompt)
    specs = fact("Specs", prompt)
    voice = fact("Voice", prompt)
    first, *rest = [s.strip() for s in specs.split(";")]
    if "playful" in voice:
        return Copy(headline=f"Meet {name}!", body=f"{first.capitalize()}! {', '.join(rest).capitalize()}. Go on.")
    return Copy(headline=name, body=f"{first.capitalize()}. {', '.join(rest).capitalize()}.")


@observable("llm.write_copy", version="fake-1")
async def write_copy(prompt: str) -> Copy:
    return llm(prompt)


def copy_prompt(name: str, specs: str, voice: str) -> str:
    return (
        "Write storefront copy: a headline and one paragraph. Use only these facts.\n"
        f"Product: {name}\nSpecs: {specs}\nVoice: {voice}"
    )


@action("storefront.edit", key=("sku",))
async def edit(args: Listing, idempotency_key: str) -> None:
    STOREFRONT[args.sku] = args.model_dump()
    CALLS.append(("edit", args.sku))


@action("storefront.unpublish", key=("sku",))
async def unpublish(args: Listing, idempotency_key: str) -> None:
    STOREFRONT.pop(args.sku, None)
    CALLS.append(("unpublish", args.sku))


@action("storefront.publish", key=("sku",), undo=unpublish, update=edit)
async def publish(args: Listing, idempotency_key: str) -> None:
    STOREFRONT[args.sku] = args.model_dump()
    CALLS.append(("publish", args.sku))


@wf.run
async def write(ctx: Ctx, item: Listed) -> str:
    p = ctx.rows(products, fields=("name", "specs"))[ctx.key]
    voice = ctx.rows(voices)[item.brand].voice
    copy = await ctx.observe(write_copy, copy_prompt(p.name, p.specs, voice))
    ctx.maintain(publish, Listing(sku=ctx.key, headline=copy.headline, body=copy.body))
    return copy.headline


ENDPOINT = Endpoint(
    [wf],
    actions=[publish, edit, unpublish],
    observables=[write_copy],
    views=[listed, products, voices],
    code_version="product-copy-1",
)
