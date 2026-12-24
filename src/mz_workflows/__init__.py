"""Workflows that stay correct while their data changes.

A workflow is a function from one row to a result. The engine runs it for each row of a
Materialize view, and again when something it read changes. What it asked for changes with it.
A compute is a part of a workflow that runs again on its own. It can do whatever a workflow can.

    from pydantic import BaseModel
    from mz_workflows import App, Ctx, EffectFailed, Live

    class Order(BaseModel):          # the columns of app.orders that the code needs
        id: str
        sku: str
        units: int
        paid: bool

    class Stock(BaseModel):
        sku: str
        units: Live                  # an integer that rules can read

    class Reservation(BaseModel):    # exactly what is set aside, and nothing else
        order: str
        sku: str
        units: int

    app = App("build-1")
    orders = app.view("app.orders", "id", Order)
    stock = app.pool("stock", over=app.view("app.stock", "sku", Stock), limit="units")

    @app.allocation(key="order")
    def reserve(r: Reservation):
        yield stock.take(r.sku, r.units)

    @app.workflow(over=orders, maintain=[reserve], commit=[reserve])
    async def fulfill(ctx: Ctx, order: Order) -> str:
        want = Reservation(order=order.id, sku=order.sku, units=order.units)
        try:
            if order.paid:
                await ctx.commit(reserve, want)
                return "confirmed"
            await ctx.maintain(reserve, want)
            return "reserved"
        except EffectFailed:
            return "declined" if order.paid else "backordered"

An unpaid order holds its stock. If its row leaves the view, the stock goes back. Once it is
paid, the same hold becomes permanent. A backordered order gets its stock when more arrives. No
code handles these changes.

What to declare:

    app.view          a table or view to read
    app.workflow      a result for each row that follows every change
    app.decision      a result for each row that is made once and never changes
    app.observable    a call to a service that only reads
    app.action        a call to a service that changes something
    app.allocation    something the engine sets aside itself, such as stock or credit
    app.pool          something that can run out. app.counter counts without a limit
    app.compute       a part of a workflow, whose caller runs again only if the answer changes
    app.loop          a step to repeat over many rows, so that a change reruns only some of them
    app.saga          commits that are reversed in turn if a later one is refused
    app.agent         a workflow whose steps a model chooses. See mz_workflows.agents

What to do with an action or an allocation:

    ctx.maintain      hold it for as long as the workflow asks, then undo it
    ctx.commit        do it once and keep it

Rules that hold everywhere:

- Read and change things only through ctx. A function can run many times, so keep files,
  clocks, random numbers and network calls out of it. Only the handlers of actions and
  observables contact a service.
- List what a function uses in uses=, maintain= and commit=. Its callers list its actions too.
- Catch EffectFailed around an awaited action, and ObservationFailed around an awaited
  observable that can fail. Catch it where you await. An exception that leaves a workflow or a
  compute stops the runtime.
- The key of an action names one thing across all workflows. The target is the exact request.
  Leave out of it whatever can change without changing the request, such as a note or a status.
- Annotate every parameter and result. Values must survive JSON.
- Declare a column as Live, and not as int, if a rule reads it or it is the limit of a pool.

To run an app, change its build name whenever its code changes, and then:

    mz-workflows-sdk build my_app:app --out app.pb    write what the runtime needs to a file
    mz-workflows install app.pb                       once, in a database that has the views
    mz-workflows run                                  the runtime
    mz-workflows-sdk serve my_app:app                 a worker that runs the Python functions

Results are in mw.workflow_outputs and mw.final_outputs. mw.waiting_requests says what a request
waits for, and mw.unknown_outcomes lists calls that somebody has to check.
"""

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mz_workflows.saga import Blocked, Compensated, Saga, Succeeded
    from mz_workflows.sdk.app import (
        Action,
        ActionCtx,
        App,
        Compute,
        Decision,
        EffectFailed,
        EffectUnknown,
        Live,
        Page,
        View,
        Workflow,
    )
    from mz_workflows.sdk.loops import Continue, Iteration, Loop, Stop
    from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Place
    from mz_workflows.sdk.rules import Counter, Pool, require, wait_for
    from mz_workflows.sdk.worker import Ctx, EffectHandle, Proposal, ReadCtx, Review
else:
    # The runtime and the protocol are in this package too, and importing them must not load the SDK.
    _MODULES = {
        "saga": "Blocked Compensated Saga Succeeded",
        "sdk.app": "Action ActionCtx App Compute Decision EffectFailed EffectUnknown Live Page View Workflow",
        "sdk.loops": "Continue Iteration Loop Stop",
        "sdk.policy": "Measured Observable ObservationFailed Place",
        "sdk.rules": "Counter Pool require wait_for",
        "sdk.worker": "Ctx EffectHandle Proposal ReadCtx Review",
    }
    _HOMES = {name: module for module, names in _MODULES.items() for name in names.split()}

    def __getattr__(name):
        if name not in _HOMES:
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        found = globals()[name] = getattr(import_module(f"{__name__}.{_HOMES[name]}"), name)
        return found


__all__ = [
    "Action",
    "ActionCtx",
    "App",
    "Blocked",
    "Compensated",
    "Compute",
    "Continue",
    "Counter",
    "Ctx",
    "Decision",
    "EffectFailed",
    "EffectHandle",
    "EffectUnknown",
    "Iteration",
    "Live",
    "Loop",
    "Measured",
    "Observable",
    "ObservationFailed",
    "Page",
    "Place",
    "Pool",
    "Proposal",
    "ReadCtx",
    "Review",
    "Saga",
    "Stop",
    "Succeeded",
    "View",
    "Workflow",
    "require",
    "wait_for",
]
