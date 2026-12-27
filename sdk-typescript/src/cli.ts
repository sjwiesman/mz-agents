// The commands of an application, for its own entry file.
import { writeFile } from "node:fs/promises";
import { parseArgs } from "node:util";
import type { Application, Artifact, Bindings } from "./application.js";
import { type serve, serveUntilStopped } from "./worker.js";

const ENDPOINT = "ws://127.0.0.1:8888/connect";
const MAX_CALL_BUDGET = 1024;
const USAGE = `usage: build --out <path>
       serve [--connect <address>] [--call-budget <calls>] [--code <id>]`;

// parseArgs keeps the last value of a repeated option. Collecting all of them lets `single` refuse it.
const OPTION = { type: "string", multiple: true } as const;

/** A mistake in the arguments or the declarations. Its message is all that the user needs. */
export class UsageError extends Error {
  override readonly name = "UsageError";
}

/** What the commands do outside of this module. Tests replace it. */
export interface CommandHost {
  readonly print: (line: string) => void;
  readonly serve: typeof serve;
}

/**
 * Run the command in the arguments of this process, and then end the process.
 *
 * ```ts
 * // worker.ts
 * import { runCommandLine } from "@materialize/workflows";
 * import { definition } from "./definition.js";
 *
 * await runCommandLine(definition, async () => {
 *   const { payments } = await import("./payments.js");
 *   return definition.bindings().bind(charge, payments(process.env.PAYMENTS_KEY));
 * });
 * ```
 *
 * `build` writes the artifact to install and prints its fingerprint. It binds no code, so it runs where
 * there are no credentials. It replaces an existing file.
 *
 * ```sh
 * node worker.js build --out app.pb
 * ```
 *
 * `serve` runs one worker until the runtime closes the connection. The first SIGTERM or Ctrl+C lets the
 * current job finish, and the second one ends the process at once. The address is
 * `ws://127.0.0.1:8888/connect` by default. The call budget is the number of nested calls without a stored
 * answer that one job can run, from 0 to 1024. `--code` identifies the code, see `WorkerOptions.code`.
 *
 * ```sh
 * node worker.js serve
 * node worker.js serve --connect wss://runtime.example.com/connect --call-budget 16
 * ```
 *
 * The status is 0 after success. If the arguments are wrong or the core refuses the declarations, this
 * prints the reason and the status is 2. Any other error rejects, which ends a process that does not catch
 * it with status 1.
 *
 * @param definition what the application declares
 * @param bind binds the code. Only `serve` calls it, so create clients in it
 * @param args the arguments after the name of the script
 */
export async function runCommandLine(
  definition: Application,
  bind: () => Bindings | Promise<Bindings>,
  args: readonly string[] = process.argv.slice(2),
): Promise<never> {
  try {
    await execute(definition, bind, args);
  } catch (error) {
    if (!(error instanceof UsageError)) throw error;
    console.error(error.message);
    process.exit(2);
  }
  // A handler that timed out can still be busy and would keep the process alive.
  process.exit(0);
}

/** Like `runCommandLine`, but does not end the process, and rejects with a `UsageError`. */
export async function execute(
  definition: Application,
  bind: () => Bindings | Promise<Bindings>,
  args: readonly string[],
  host: CommandHost = { print: console.log, serve: serveUntilStopped },
): Promise<void> {
  const [command, ...rest] = args;
  switch (command) {
    case "build": {
      const values = parsed(() => parseArgs({ args: rest, options: { out: OPTION } }).values);
      const path = single("--out", values.out);
      if (!path) throw mistake("build needs --out");
      const { artifact, fingerprint } = build(definition);
      await writeFile(path, artifact);
      host.print(fingerprint);
      return;
    }
    case "serve": {
      const options = { connect: OPTION, "call-budget": OPTION, code: OPTION };
      const values = parsed(() => parseArgs({ args: rest, options }).values);
      const address = endpoint(single("--connect", values.connect) ?? ENDPOINT);
      const budget = single("--call-budget", values["call-budget"]);
      const code = single("--code", values.code);
      const settings = {
        ...(budget === undefined ? {} : { callBudget: callBudget(budget) }),
        ...(code === undefined ? {} : { code }),
      };
      const { artifact } = build(definition);
      // The worker refuses code that is bound to an application with another artifact.
      await host.serve(await bind(), artifact, address, settings);
      return;
    }
    default:
      throw new UsageError(USAGE);
  }
}

function mistake(message: string): UsageError {
  return new UsageError(`${message}\n${USAGE}`);
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function parsed<T>(parse: () => T): T {
  try {
    return parse();
  } catch (error) {
    throw mistake(messageOf(error));
  }
}

function single(option: string, values: readonly string[] = []): string | undefined {
  if (values.length > 1) throw mistake(`${option} is given twice`);
  return values[0];
}

function build(definition: Application): Artifact {
  try {
    return definition.build();
  } catch (error) {
    throw new UsageError(`${definition.buildId}: ${messageOf(error)}`, { cause: error });
  }
}

function endpoint(text: string): URL {
  const address = URL.parse(text);
  if (address?.protocol === "ws:" || address?.protocol === "wss:") return address;
  throw new UsageError(`--connect takes an address that starts with ws:// or wss://, not ${text}`);
}

function callBudget(text: string): number {
  const calls = /^\d+$/.test(text) ? Number(text) : -1;
  if (calls >= 0 && calls <= MAX_CALL_BUDGET) return calls;
  throw new UsageError(`--call-budget takes a number from 0 to ${MAX_CALL_BUDGET}, not ${text}`);
}
