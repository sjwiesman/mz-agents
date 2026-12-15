"""One independent owner per document page."""

import asyncio

from pydantic import BaseModel

from mz_workflows import App, Ctx

app = App("batch-1")


class Page(BaseModel):
    page: str
    version: int


pages = app.view("app.pages", "page", Page)


@app.observable()
async def inspect_page(page: Page) -> int:
    # Simulate an external document service that reports missing captions.
    print("Checking", page.page, "version", page.version, flush=True)
    await asyncio.sleep(1)
    missing = int(page.page == "cover" and page.version == 1)
    print("Finished", page.page, flush=True)
    return missing


@app.workflow(over=pages, observes=[inspect_page])
async def check(ctx: Ctx, page: Page) -> int:
    return await ctx.observe(inspect_page, page)
