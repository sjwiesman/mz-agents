"""Remind the current reviewer once per open assignment."""

from datetime import datetime

from pydantic import BaseModel

from mz_workflows import App, Ctx, Operation


class Reminder(BaseModel):
    ticket: str
    generation: int
    reviewer: str


class Assignment(Reminder):
    remind_at: datetime


app = App("reviews-1")
inbox = app.view("app.inbox", "ticket", Assignment)


@app.action("commit", key=lambda task: f"{task.ticket}/{task.generation}")
async def notify(op: Operation[Reminder, str]) -> str:
    return f"sent/{op.key}"


@app.workflow(over=inbox, actions=[notify])
async def remind(ctx: Ctx, task: Assignment) -> str:
    await ctx.sleep_until(task.remind_at)
    reminder = Reminder(ticket=task.ticket, generation=task.generation, reviewer=task.reviewer)
    return await ctx.commit(notify, reminder)
