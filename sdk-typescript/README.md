# TypeScript SDK for Materialize workflows

`@materialize/workflows` is an alpha ESM package for Node 24.2 or later. Build it from this checkout. The package contains the [Rust core](../sdk-core/) compiled to WebAssembly and its protocol descriptors. Node owns the connection, timers and user callbacks.

## Hold inventory for an order

Declare the data, the operation, and which workflow may use it. The types of the handler arguments and results follow from the declarations.

```ts
import { action, application, t, view, workflow } from "@materialize/workflows";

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
