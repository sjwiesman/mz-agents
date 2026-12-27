// Tests of the command line. They need the Wasm module, and no runtime or network.
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type TestContext, test } from "node:test";
import { type Bindings, application } from "../src/application.js";
import { type CommandHost, UsageError, execute, runCommandLine } from "../src/cli.js";
import { view, workflow } from "../src/definitions.js";
import { t } from "../src/schema.js";

const Order = t.record({ id: t.text });
const orders = view("app.orders", { key: "id", row: Order });
const ship = workflow("ship", { over: orders, output: t.text });
const shipping = application("shipping-1", ship);
const invalid = application("invalid-1", view("orders", { key: "id", row: Order }));

const bound = () => shipping.bindings().bind(ship, async (_ctx, { id }) => id);
const unused = (): Bindings => assert.fail("this command binds no code");

/** A host that records what a command does. */
function recorder() {
  const lines: string[] = [];
  const served: Parameters<CommandHost["serve"]>[] = [];
  const threads: [string, number][] = [];
  const host: CommandHost = {
    print: (line) => void lines.push(line),
    serve: async (...given) => void served.push(given),
    serveThreads: async (address, workers) => void threads.push([String(address), workers]),
  };
  return { host, lines, served, threads };
}

async function artifactPath(context: TestContext): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), "mz-workflows-"));
  context.after(() => rm(directory, { recursive: true }));
  return join(directory, "app.pb");
}

/** Replace the exit of the process with an error that has its status. */
function trapExit(context: TestContext): void {
  context.mock.method(process, "exit", (status?: number | string | null): never => {
    throw new Error(`exit ${status}`);
  });
}

test("a command line explains a mistake", async () => {
  const mistakes: [RegExp, ...string[]][] = [
    [/^usage:/],
    [/^usage:/, "deploy"],
    [/build needs --out/, "build"],
    [/--out.* argument missing/, "build", "--out"],
    [/Unknown option '--connect'/, "build", "--connect", "ws://localhost/"],
    [/Unexpected argument 'extra'/, "build", "--out", "a", "extra"],
    [/--out is given twice/, "build", "--out", "a", "--out", "b"],
    [/Unknown option '--out'/, "serve", "--out", "a"],
    [/starts with ws:\/\//, "serve", "--connect", "http://localhost/"],
    [/starts with ws:\/\//, "serve", "--connect", "not an address"],
    [/from 0 to 1024/, "serve", "--call-budget", "1025"],
    [/from 0 to 1024/, "serve", "--call-budget=-1"],
    [/from 0 to 1024/, "serve", "--call-budget", "1.5"],
    [/from 0 to 1024/, "serve", "--call-budget", "many"],
    [/from 0 to 1024/, "serve", "--call-budget="],
    [/from 1 to 1024/, "serve", "--workers", "0"],
    [/from 1 to 1024/, "serve", "--workers", "many"],
  ];
  for (const [message, ...args] of mistakes) {
    const { host, lines, served } = recorder();
    await assert.rejects(
      execute(shipping, unused, args, host),
      (error: unknown) => error instanceof UsageError && message.test(error.message),
      args.join(" "),
    );
    assert.deepEqual([lines, served], [[], []]);
  }
});

test("build writes the artifact, prints its fingerprint and binds no code", async (context) => {
  const path = await artifactPath(context);
  const { host, lines } = recorder();
  await execute(shipping, unused, ["build", "--out", path], host);
  const { artifact, fingerprint } = shipping.build();
  assert.deepEqual(new Uint8Array(await readFile(path)), new Uint8Array(artifact));
  assert.deepEqual(lines, [fingerprint]);
});

test("refused declarations are a mistake, and nothing is written or bound", async (context) => {
  const path = await artifactPath(context);
  for (const args of [["build", "--out", path], ["serve"]]) {
    await assert.rejects(
      execute(invalid, unused, args, recorder().host),
      (error: unknown) => error instanceof UsageError && /^invalid-1: .*schema\.relation/s.test(error.message),
    );
  }
  await assert.rejects(readFile(path), { code: "ENOENT" });
});

test("serve passes on the code, the artifact, the address and the budget", async () => {
  const bindings = bound();
  const { artifact } = shipping.build();
  const cases = [
    { args: [], address: "ws://127.0.0.1:8888/connect", options: {} },
    { args: ["--connect", "wss://example.com/connect"], address: "wss://example.com/connect", options: {} },
    { args: ["--workers", "1"], address: "ws://127.0.0.1:8888/connect", options: {} },
    { args: ["--call-budget", "0"], address: "ws://127.0.0.1:8888/connect", options: { callBudget: 0 } },
    { args: ["--call-budget=1024"], address: "ws://127.0.0.1:8888/connect", options: { callBudget: 1024 } },
    { args: ["--code", "9c2e"], address: "ws://127.0.0.1:8888/connect", options: { code: "9c2e" } },
  ];
  for (const { args, address, options } of cases) {
    const { host, lines, served } = recorder();
    await execute(shipping, async () => bindings, ["serve", ...args], host);
    const [call, ...others] = served;
    assert.ok(call);
    assert.equal(call[0], bindings);
    assert.deepEqual(call[1], artifact);
    assert.equal(String(call[2]), address);
    assert.deepEqual(call[3], options);
    assert.deepEqual([others, lines], [[], []]);
  }
});

test("several workers bind their code in their own threads", async () => {
  const { host, served, threads } = recorder();
  await execute(shipping, unused, ["serve", "--workers", "8"], host);
  assert.deepEqual([served, threads], [[], [["ws://127.0.0.1:8888/connect", 8]]]);
});

test("serve rejects with the error of the binding code or the worker", async () => {
  const failure = new Error("no credentials");
  const fail = async () => {
    throw failure;
  };
  const isFailure = (error: unknown) => error === failure;
  const { host, served } = recorder();
  await assert.rejects(execute(shipping, fail, ["serve"], host), isFailure);
  assert.deepEqual(served, []);
  await assert.rejects(execute(shipping, bound, ["serve"], { ...host, serve: fail }), isFailure);
});

test("a command ends the process with its status", async (context) => {
  trapExit(context);
  const printed = context.mock.method(console, "log", () => {});
  const complained = context.mock.method(console, "error", () => {});
  const path = await artifactPath(context);

  await assert.rejects(runCommandLine(shipping, unused, ["build", "--out", path]), /^Error: exit 0$/);
  assert.deepEqual(printed.mock.calls.map((call) => call.arguments), [[shipping.build().fingerprint]]);
  assert.equal(complained.mock.callCount(), 0);

  await assert.rejects(runCommandLine(shipping, unused, ["build"]), /^Error: exit 2$/);
  assert.equal(complained.mock.callCount(), 1);

  // An error that is not a mistake of the user keeps its stack.
  const failure = new Error("no credentials");
  const fail = () => {
    throw failure;
  };
  await assert.rejects(runCommandLine(shipping, fail, ["serve"]), (error: unknown) => error === failure);
  assert.equal(complained.mock.callCount(), 1);
});
