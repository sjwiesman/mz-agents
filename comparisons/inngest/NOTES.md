# Inngest

Written against `inngest` 0.5.20 for `REACTIVITY.md`. Only the reactive scenarios S2c and S3c exist. Import-checked. Not run against a dev server or a Neon database, so every statement about behavior is reasoned from the code and the documentation. The shape of the Neon event's data (the row as `new`) is assumed.

Lines are counted without imports, blank lines, comments or docstrings.

## The route

Unverified, read from the documentation and not checked in this repository: the Neon integration turns row changes into events with no pipeline the user runs (https://www.inngest.com/docs/features/events-triggers/neon). It needs logical replication on a Neon database, supports "a single database connection per-account", and only the production environment. The Neon guide names the events `db/<table>.<operation>` (https://neon.com/docs/guides/logical-replication-inngest). Whether Inngest offers the same for Postgres hosts other than Neon was not checked.

## S2c. React to a chargeback

- **Lines:** 98, in three functions and the stubs of an application table.
- **How it works:** `cancel=` cancels a waiting ticket run when a chargeback opens on its order. A second function, on `inngest/function.cancelled`, withdraws the review request and mails the customer (https://www.inngest.com/docs/reference/system-events/inngest-function-cancelled). A third, on every change of `payment_state`, reverses a refund already made, or restarts a cancelled ticket when the chargeback clears. The functions find each other through `tickets`, a table this application owns.
- **Gaps:**
  - "Cancellation takes effect between steps", and it "does not undo a call that already completed" (https://www.inngest.com/docs/features/inngest-functions/cancellation). A refund step in flight finishes, so the step reads the flag before and after paying.
  - A cancelled run cannot resume. When the chargeback clears, the ticket starts over: the model and the reviewer are asked again and the four-hour wait restarts. S2 asks to carry on.
  - A chargeback that opened before the run existed cancels nothing, so the first step reads the flag.

## S3c. Wait for a data condition

- **Lines:** 22.
- **How it works:** a read of the status, `wait_for_event` on `db/shipments.updated` with a seven-day timeout, and a second read when it times out.
- **Gaps:** "The wait only sees events sent after it starts listening. A matching event sent earlier will not resume this wait" (https://www.inngest.com/docs/features/inngest-functions/steps-workflows/wait-for-event). A delivery between the first read and the start of the wait is found only by the read at the deadline, seven days late.

## S9 and S10

Not written. The shape is a function per insert with `cancel=` on the delete and a cleanup function, with the limits S2c shows.
