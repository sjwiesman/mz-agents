"""Typed projections for an application using the optional local input journal."""

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Stream(BaseModel):
    stream: str


class Entry(Stream):
    ordinal: int
    request_id: str
    body: str


class Journal:
    """Register once per app. Use one database per trust boundary."""

    def __init__(self, app: App):
        self.streams = app.view("journal.heads", "stream", Stream)
        self.entries = app.view("journal.entries", "entry_key", Entry)

    def get(self, ctx: Ctx, stream: str, ordinal: int) -> Entry | None:
        """An absent successor is a tracked read and wakes the loop on append."""
        return ctx.rows(self.entries).get(f"{stream}/{ordinal}")
