# Embedded worker examples

These small Python applications run on the same Rust core as the [Java](../../sdk-java/example/) and [TypeScript](../../sdk-typescript/examples/) workers. They use local stand-ins for services. No model credentials are needed.

| Application | What to look for |
| --- | --- |
| [Pricing](pricing.py) | Read a rate, then ask the same nested question twice |
| [Shipping](shipping.py) | Quote an order and book capacity with a carrier that supports lookups |
| [Reminders](reminders.py) | Wait for a deadline and decide whether to reserve a truck |
| [Holds](holds.py) | Maintain a seat reservation and release it when the request disappears |
| [Returns](returns.py) | Count items in a loop and compensate a pick when shipping fails |
| [Trips](trips.py) | Sum fares across legs and cancel a flight if the hotel declines the booking |
| [Advice](advice.py) | Ask a scripted agent to propose a refund |
| [Support](support.py) | Look up an order, issue a refund and propose a discount in separate turns |

## Build and serve

Run these commands from the repository root. Replace `trips` with any application name in the table. Building the artifact needs no database.

```sh
uv run --locked mz-workflows-sdk build examples.embedded.trips --out trips.pb
```

Install the artifact on a runtime with the application's input views. To serve the worker, use the WebSocket address printed by the runtime.

```sh
uv run --locked mz-workflows-sdk serve examples.embedded.trips --connect "$WORKER_URL"
```

Two examples also have specialized launchers. [shipping_worker.py](shipping_worker.py) takes a shared carrier log, so another worker can look up a booking by operation ID. [pricing_sessions.py](pricing_sessions.py) opens one connection per session for the socket benchmark. Both check the artifact before connecting.

```sh
uv run --locked mz-workflows-sdk build examples.embedded.shipping --out shipping.pb
uv run --locked python -m examples.embedded.shipping_worker shipping.pb "$WORKER_URL" carrier.log

uv run --locked mz-workflows-sdk build examples.embedded.pricing --out pricing.pb
uv run --locked python -m examples.embedded.pricing_sessions pricing.pb "$BENCHMARK_URL" 2
```

## Verify the examples

Run the trips and support scenarios without a database and check the shipping carrier locally.

```sh
uv run --locked pytest -q tests/sdk/test_embedded_apps.py tests/sdk/test_shipping.py
```

The [cross-language checks](../../tests/conformance/embedded/README.md) compare artifacts, replay assignments and hand work between SDKs.
