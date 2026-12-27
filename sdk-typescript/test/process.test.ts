// Several workers in one process, on real threads and a real socket. The runtime is a script.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { type TestContext, test } from "node:test";
import { type WorkerOptions, serve } from "../src/worker.js";
import { FAILED, LEFT, REFUSED, type Runtime, play } from "./runtime.js";
import { bindings, shop } from "./shop.js";

const entry = new URL("./shop.js", import.meta.url);
const { artifact } = shop.build();

/** Serve the shop. Each thread runs the file shop.js, which needs an address to do so and never uses it. */
async function served(
  options: WorkerOptions,
  script: (runtime: Runtime) => Promise<void>,
  check: (serving: Promise<void>) => Promise<void> = (serving) => serving,
): Promise<void> {
  process.env.SHOP_ADDRESS = "unused";
  try {
    await play(script, (address) => check(serve(bindings(), artifact, address, { entry, ...options })));
  } finally {
    delete process.env.SHOP_ADDRESS;
  }
}

/** Keep what the process logs out of the output of the tests. */
function quiet(context: TestContext): () => string {
  const log = context.mock.method(console, "error", () => {});
  return () => log.mock.calls.map((call) => call.arguments.join(" ")).join("\n");
}

for (const workers of [1, 4]) {
  test(`${workers} workers take jobs again and again, and long frames go through whole`, async () => {
    const everyone = Array.from({ length: workers }, (_, i) => i + 1);
    await served({ workers }, async (runtime) => {
      await runtime.all("hello", ...everyone);
      for (const does of ["short", "x".repeat(200_000)]) {
        for (const worker of everyone) runtime.invoke(worker, "ship", { id: "A", does });
        await runtime.all("finish", ...everyone);
      }
      runtime.close();
    });
  });

  test(`another worker replaces one that the runtime ended, of ${workers}`, async (context) => {
    const log = quiet(context);
    await served({ workers }, async (runtime) => {
      await runtime.all("hello", 1);
      runtime.end(1, FAILED, "for a test");
      await runtime.all("hello", workers + 1);
      runtime.invoke(workers + 1, "ship", { id: "A", does: "short" });
      await runtime.all("finish", workers + 1);
      runtime.close();
    });
    assert.match(log(), /the runtime ended a worker: for a test/);
  });

  test(`a process that stops lets its jobs end, with ${workers} workers`, async () => {
    const stop = new AbortController();
    const everyone = Array.from({ length: workers }, (_, i) => i + 1);
    await served({ workers, stop: stop.signal }, async (runtime) => {
      await runtime.all("hello", ...everyone);
      runtime.invoke(1, "ship", { id: "A", does: "nap" });
      stop.abort();
      await runtime.all("leave", ...everyone);
      await runtime.all("finish", 1);
      for (const worker of everyone) runtime.end(worker, LEFT, "");
      await runtime.closed;
    });
  });
}

test("a worker that computes holds up nobody else", async () => {
  await served({ workers: 2 }, async (runtime) => {
    await runtime.all("hello", 1, 2);
    runtime.invoke(1, "ship", { id: "A", does: "loop" });
    for (let i = 0; i < 3; i++) {
      runtime.invoke(2, "ship", { id: "B", does: "short" });
      await runtime.all("finish", 2);
    }
    // Its thread never ends by itself, and another worker takes its place.
    runtime.end(1, FAILED, "");
    await runtime.all("hello", 3);
    runtime.close();
  });
});

for (const [does, expected] of [
  ["crash", /nobody catches this/],
  ["exit", /ended with code 3/],
] as const) {
  test(`a thread that ends by itself is only one worker: ${does}`, async (context) => {
    const log = quiet(context);
    await served({ workers: 2 }, async (runtime) => {
      await runtime.all("hello", 1, 2);
      runtime.invoke(1, "ship", { id: "A", does });
      await runtime.all("end", 1);
      runtime.end(1, 0, "");
      runtime.invoke(2, "ship", { id: "B", does: "short" });
      await runtime.all("finish", 2);
      await runtime.all("hello", 3);
      runtime.close();
    });
    assert.match(log(), expected);
  });
}

test("a process gives up when its workers keep failing", async (context) => {
  quiet(context);
  await served(
    { workers: 1 },
    async (runtime) => {
      for (const worker of [1, 2, 3]) {
        await runtime.all("hello", worker);
        runtime.end(worker, FAILED, "for a test");
      }
      await runtime.closed;
    },
    (serving) => assert.rejects(serving, /3 workers failed one after the other/),
  );
});

test("a process that is refused lets its jobs end and says why", async () => {
  await served(
    { workers: 2 },
    async (runtime) => {
      await runtime.all("hello", 1, 2);
      runtime.invoke(1, "ship", { id: "A", does: "nap" });
      runtime.end(2, REFUSED, "other code");
      await runtime.all("leave", 1);
      await runtime.all("finish", 1);
      runtime.end(1, LEFT, "");
      await runtime.closed;
    },
    (serving) => assert.rejects(serving, /refused the worker: other code/),
  );
});

test("a connection that is lost ends every worker", async () => {
  await served(
    { workers: 2 },
    async (runtime) => {
      await runtime.all("hello", 1, 2);
      runtime.invoke(1, "ship", { id: "A", does: "nap" });
      runtime.cut();
    },
    (serving) => assert.rejects(serving, /closed with code 1006/),
  );
});

test("a process whose first workers cannot start does not connect", async () => {
  process.env.SHOP_BROKEN = "yes";
  try {
    const serving = serve(bindings(), artifact, "ws://127.0.0.1:1", { workers: 2, entry });
    await assert.rejects(serving, /no credentials/);
  } finally {
    delete process.env.SHOP_BROKEN;
  }
});

test("the number of workers is checked", async () => {
  for (const workers of [0, 1.5, 1025]) {
    await assert.rejects(serve(bindings(), artifact, "ws://127.0.0.1:1", { workers, entry }), RangeError);
  }
});

test("a program serves with threads that run its entry file again, and stops on a signal", async () => {
  await play(
    async (runtime) => {
      await runtime.all("hello", 1, 2);
      runtime.invoke(1, "ship", { id: "A", does: "nap" });
      program?.kill("SIGTERM");
      await runtime.all("leave", 1, 2);
      await runtime.all("finish", 1);
      runtime.end(1, LEFT, "");
      runtime.end(2, LEFT, "");
      await runtime.closed;
    },
    async (address) => {
      const args = [new URL("./command.js", import.meta.url).pathname, "serve", "--connect", address, "--workers", "2"];
      program = spawn(process.execPath, args, { stdio: "inherit" });
      const [status] = await once(program, "exit");
      assert.equal(status, 0);
    },
  );
});
let program: ReturnType<typeof spawn> | undefined;
