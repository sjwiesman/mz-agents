// What one run of a function can ask of the worker.
import type { Core } from "./core.js";
import type { Resume } from "./wire.js";

/** The worker as one run of a function sees it. It works only until that run ends. */
export interface Host {
  readonly core: Core;
  /**
   * Give the core one operation, such as `{ read: { source, key } }`, and wait until the function has control
   * again. The host adds the token of the run to the operation. It is valid only inside `request`.
   *
   * It rejects with a ToolError if the core declines a request of a tool, and with a Misuse if the core
   * refuses the operation for any other reason. Nothing has changed then.
   */
  ask(input: object): Promise<Resume>;
  /**
   * Run something that asks. A function has one request at a time, and a second one rejects before `run`
   * starts. `what` names the request in errors.
   */
  request<T>(what: string, run: () => Promise<T>): Promise<T>;
}
