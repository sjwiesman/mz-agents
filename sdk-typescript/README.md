# TypeScript SDK for Materialize workflows

`@materialize/workflows` is an alpha ESM package for Node 24.2 or later. Build it from this checkout. The package contains the [Rust core](../sdk-core/) compiled to WebAssembly and its protocol descriptors. Node owns the connection, timers and user callbacks.

## Hold inventory for an order

Declare the data, the operation, and which workflow may use it. The types of the handler arguments and results follow from the declarations.

```ts
import { action, application, serve, t, view, workflow } from "@materialize/workflows";

const Order = t.record({ id: t.text, quantity: t.integer });
const orders = view("app.inventory", { key: "id", row: Order });
const reserve = action("reserve", {
  target: Order,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  updatable: true,
  undoable: true,
});
const ship = workflow("ship", { over: orders, output: t.text, maintains: [reserve] });
const definition = application("inventory-1", ship);
const { artifact, fingerprint } = definition.build();

const worker = definition.bindings()
  .bind(ship, (ctx, order) => ctx.maintain(reserve, order))
  .bind(reserve, {
    apply: (ctx, order) => warehouse.hold(order, ctx.operation),
    update: (ctx, receipt, order) => warehouse.change(receipt, order, ctx.operation),
    undo: (ctx, receipt) => warehouse.release(receipt, ctx.operation),
  });
```

Supply your own warehouse client. Use the operation ID as the idempotency key for each change. The runtime asks the worker to update the hold as the quantity changes and release it when the order disappears. The [runnable inventory example](consumer/inventory.ts) uses a test warehouse.

Building the artifact needs no provider or connection. Change the build ID when the code or declarations change. Deploy the artifact to the runtime and pass the same bytes to `await serve(worker, artifact, address)`. Only the worker needs the application code.

## Choose a declaration

| When you want to… | Use | Runnable example |
| --- | --- | --- |
| Follow changing rows, read another view, reuse a computation or recover an unknown booking | `view`, `workflow`, `compute`, `action` with `lookup` | [Shipping](examples/shipping.ts) |
| Decide once, fall back when refused or set a timer | `decision`, `ctx.sleepUntil`, `ctx.readAt` | [Reminders](examples/reminders.ts) |
| Decide a page of rows or sample available stock | `page`, `ctx.items`, `pool` with `sampledBy` | [Offline consumer](consumer/offline.ts) |
| Quote a price, charge for actual usage, reserve a budget or promote a hold | `observable`, `measured`, `allocation`, `counter`, `Rule` | [Providers](examples/providers.ts) |
| Repeat a step or reverse earlier commits if a later one fails | `loop`, `saga`, `compensate` | [Returns](examples/returns.ts) |
| Ask a model to suggest a change | `model`, `agent`, `tool` with `proposes` | [Advice](examples/advice.ts) |
| Let a tool hold a resource and account for model usage | `scripted`, `maintains`, `rules` | [Dispatch](examples/dispatch.ts) |

The [feature map](../docs/sdk-parity.md) lists the corresponding Python and Java APIs. The [type declarations](src/schema.ts) describe wire types. Use `Infer<typeof Order>` for the TypeScript type of an order, `t.bigint` for integers beyond the safe range, and `t.optional` for a nullable field. A missing row reads as `undefined`, and `getOrWait` suspends the function until the row exists.

## Wait for effects

Functions can run again from the top. Keep them deterministic and list every dependency in their grants. Use `ctx.freeze` on a compute or agent to retain the first answer. Await each context operation before starting the next. When requests should be outstanding together, declare them in order, then wait for the group.

```ts
const booking = await ctx.declare.commit(book, order);
const quote = await ctx.declare.observe(price, order.sku);
const [receipt, cents] = await ctx.all(booking, quote);
```

A handle belongs to the invocation that declared it. Its `outcome()` reports what is currently known. `Refused` means the action did nothing, `ObservationFailed` means a question failed, and `Unknown` means the action might have happened. Throw `Retryable` from a provider only when this attempt definitely did nothing and another attempt may work.

## Run or test a worker

For a command-line entry point, call `await runCommandLine(definition, () => worker)`. The `build --out app.pb` command writes the artifact and prints its fingerprint. The `serve --connect ws://127.0.0.1:8888/connect --call-budget 16` command binds handlers and starts the worker. Add `--code` to replace the hash of the handlers with [an ID of your own](../README.md#deploy-new-code), such as a commit. `serve` runs provider startup hooks before connecting. The first SIGTERM or Ctrl+C lets the current jobs finish. In your own entry file `serveUntilStopped` does the same. Use `runWorker` for a custom connection.

Add `--workers 8` to run eight jobs at a time in one worker process, or pass `{ workers: 8 }` to `serve`. Each worker has a thread of its own, and they share one connection. So a handler that computes holds up nobody else, and an error that nobody catches ends only its own thread. Functions cannot move between threads, so each thread runs your entry file again, up to its call of `serve`. Code before that call runs once in every thread, and code after it only in the main one. Each thread has its own copy of every module and client. [Run several workers in one process](../README.md#run-several-workers-in-one-process) compares threads with processes.

Another worker replaces one that fails. If they keep failing and no job ends, the others finish their jobs and `serve` rejects.

For local tests import the separate testing entry point. It runs the worker and Wasm session with scripted answers, skips provider startup and requires no database. To exercise a provider itself, use the kit’s `apply`, `update`, `undo`, `lookup`, `compensate` or `observe` method.

```ts
import { WorkerTestKit, on } from "@materialize/workflows/testing";

const kit = WorkerTestKit.of(worker).answering(
  on.maintain(reserve, (order) => `held ${order.id}`),
);
const run = await kit.run(ship, { id: "A", quantity: 2 });
console.log(run.result()); // held A
```

## Build and test

From the repository root, with Rust and Node installed, run

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --target wasm32-unknown-unknown
npm ci --prefix sdk-typescript --ignore-scripts
npm test --prefix sdk-typescript
node sdk-typescript/build/examples/shipping.js /tmp/shipping.pb
```

Use `npm pack` in this directory to create a local tarball after the build. The [consumer check](consumer/check.sh) installs that tarball in a fresh project, compiles it and serves the inventory application. See the [embedded checks](../tests/conformance/embedded/README.md) for the database and runtime setup.
