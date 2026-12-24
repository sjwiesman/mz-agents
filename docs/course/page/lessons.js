// The lessons, in order. `solution` is one program that does the task, and `extra` is a second log used
// only for checking. In a lesson marked `play` the reader is the model, and `goal` looks at the result
// and returns what is still wrong. `sql` shows the views that the log stands in for.
const LESSONS = [
{ id: 'start', at: 1, part: 'Workflows', title: 'An answer that stays right',
  text: `<p>You know views that stay up to date. A <b>workflow</b> is a Python function that does the same. It runs once for each row of a view, and its return value is a row in <code>mw.workflow_outputs</code>. When something it read changes, it runs again.</p>
<p>The workflow below compares invoices with deliveries. Click through the times on the right. At time 2 the rest of PO-7 arrives and INV-1 becomes <code>"matched"</code>. INV-2 never read that row, so it is left alone. At time 4 INV-1 is withdrawn, and its answer goes with it.</p>
<p><code>over=</code> names the view that drives the workflow. <code>uses=</code> lists everything else it may read. You write no triggers and no code to clean up.</p>`,
  program: `from pydantic import BaseModel
from mz_workflows import App, Ctx


class Invoice(BaseModel):
    id: str
    po: str
    qty: int


class Receipt(BaseModel):
    po: str
    qty: int


app = App("lesson")
invoices = app.view("app.invoices", "id", Invoice)
receipts = app.view("app.receipts", "po", Receipt)


@app.workflow(over=invoices, uses=[receipts])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    receipt = ctx.read(receipts, invoice.po)
    if receipt and receipt.qty >= invoice.qty:
        return "matched"
    return "short"
`,
  log: `0 + invoices id=INV-1 po=PO-7 qty=10
0 + invoices id=INV-2 po=PO-8 qty=3
1 + receipts po=PO-7 qty=4
2 + receipts po=PO-7 qty=10
3 + receipts po=PO-8 qty=5
4 - invoices id=INV-1`,
  sql: `CREATE VIEW app.invoices AS
  SELECT id, po, qty FROM invoice_lines WHERE status = 'open';

CREATE VIEW app.receipts AS
  SELECT po, sum(qty)::int AS qty FROM deliveries GROUP BY po;`,
  task: `At time 3, five units arrive for an invoice of three. Return <code>"over"</code> when more arrived than was ordered.`,
  hint: `Test for more than the ordered quantity first: <code>if receipt and receipt.qty &gt; invoice.qty:</code>. Then <code>==</code> is a match, and everything else is short.`,
  solution: `from pydantic import BaseModel
from mz_workflows import App, Ctx


class Invoice(BaseModel):
    id: str
    po: str
    qty: int


class Receipt(BaseModel):
    po: str
    qty: int


app = App("lesson")
invoices = app.view("app.invoices", "id", Invoice)
receipts = app.view("app.receipts", "po", Receipt)


@app.workflow(over=invoices, uses=[receipts])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    receipt = ctx.read(receipts, invoice.po)
    if receipt and receipt.qty > invoice.qty:
        return "over"
    if receipt and receipt.qty == invoice.qty:
        return "matched"
    return "short"
`,
  extra: `0 + receipts po=PO-1 qty=7
1 + invoices id=INV-9 po=PO-1 qty=7
2 + invoices id=INV-9 po=PO-1 qty=6
3 - receipts po=PO-1` },

{ id: 'you-are-the-model', at: 1, part: 'Agents', title: 'You play the model', play: true,
  text: `<p>An <b>agent</b> is a workflow whose steps a model chooses. Rows in a view start it, and nobody is watching. This one finds a dock for each load. Here, <b>you</b> are the model: read what the agent is told, then call a tool or finish.</p>
<p>Dock A is full and dock B has one space. The rules under <code>reserve</code> decide whether you get a dock, not you. If you are refused, you hear why and can try something else.</p>
<p>At time 3 a space opens at dock A. Watch who gets asked again, and from which point.</p>`,
  program: `from typing import Literal

from course import You
from pydantic import BaseModel
from mz_workflows import App, Ctx, Live

Name = Literal["A", "B"]


class Load(BaseModel):
    id: str
    notes: str


class Dock(BaseModel):
    dock: str
    spaces: Live


class Slot(BaseModel):
    load: str
    dock: str


class Plan(BaseModel):
    dock: Name | None


app = App("lesson")
loads = app.view("app.loads", "id", Load)
docks = app.view("app.docks", "dock", Dock)
room = app.pool("room", over=docks, limit="spaces")
placed = app.pool("placed", limit=1)
model = app.model("model", You())


@app.allocation(key=lambda slot: f"{slot.load}/{slot.dock}")
def reserve(slot: Slot):
    yield room.take(slot.dock, 1)
    yield placed.take(slot.load, 1)  # one dock for each load


@app.tool(maintain=[reserve])
async def hold_dock(ctx: Ctx, case: Load, dock: Name) -> str:
    """Hold a dock for this load. If it is full, try another."""
    await ctx.maintain(reserve, Slot(load=case.id, dock=dock))
    return f"You have dock {dock}."


dispatcher = app.agent(
    "dispatcher",
    over=loads,
    prompt=lambda load: f"Load {load.id}. Docks: A, B. {load.notes}",
    model=model,
    output=Plan,
    instructions="Hold one dock, then report it. Report none if every dock is full.",
    tools=[hold_dock],
    maintain=[reserve],
)
`,
  log: `0 + docks dock=A spaces=0
0 + docks dock=B spaces=1
1 + loads id=L1 notes="Fragile."
2 + loads id=L2 notes="Two pallets."
3 + docks dock=A spaces=1`,
  sql: `CREATE VIEW app.loads AS
  SELECT id, notes FROM orders WHERE status = 'arriving';

CREATE VIEW app.docks AS
  SELECT dock, sum(change)::bigint AS spaces FROM dock_hours GROUP BY dock;`,
  task: `Get a dock for both loads, and report the dock that each one holds. Answer until nobody asks you anything.`,
  hint: `Ask for dock A first, even though it is full. A refusal is something the agent read, so the run comes back to it when dock A opens. If you never ask for A, nothing brings the run back.`,
  goal(result) {
    const now = result.times.at(-1);
    for (const load of ['L1', 'L2']) {
      const run = now.decision_status.find(r => r.row_key === load)?.last_value, dock = run?.output?.dock;
      const held = heldBy(result, load);
      if (!held) return `${load} holds no dock. ${load === 'L2' ? 'Did its run ask for dock A at time 2? Without that, nothing brings it back when A opens.' : ''}`;
      if (dock !== held) return `${load} holds dock ${held}, but its report says ${dock ?? 'none'}.`;
    }
  },
  done: `Both loads have a dock. At time 3 only L2’s run went on, from the refusal. You were not asked about L1 again, and nothing in the program says so.` },
];

// The dock that a load holds after everything in the log, from the allocations made and given back.
function heldBy(result, load) {
  let held;
  for (const e of result.trace) {
    const [of, dock] = e.args.split('/');
    if (of === load && e.what === 'held') held = dock;
    if (of === load && e.what === 'released' && held === dock) held = undefined;
  }
  return held;
}
