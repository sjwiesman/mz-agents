// Where the code of one worker runs, and how it talks to its process.
//
//   process                              worker
//   Body.tell({ kind: "frame" })  ────▶  Seat.hear        the runtime sent a frame
//   hear({ kind: "frame" })       ◀────  Seat.send        the worker sends one
//
// The only worker of a process shares its thread, and both arrows are calls. Each of several workers has a
// thread, and the arrows are messages. A thread cannot get functions, so it runs the entry file of the program
// again. When that comes to `serve`, it finds the port to its process and takes jobs.
import { MessageChannel, MessagePort, Worker as Thread, isMainThread, workerData } from "node:worker_threads";
import type { Place } from "./transport.js";

const PORT = "mz-workflows.port";

export type FromWorker =
  | { readonly kind: "open"; readonly hello: Uint8Array; readonly farewell: Uint8Array }
  | { readonly kind: "frame"; readonly frame: Uint8Array }
  | { readonly kind: "working"; readonly busy: boolean }
  /** Its code has ended. It says nothing after that. */
  | { readonly kind: "finished"; readonly error: unknown };

export type ToWorker =
  | { readonly kind: "frame"; readonly frame: Uint8Array }
  | { readonly kind: "end"; readonly error: Error };

/** The code of one worker, as its process sees it. */
export interface Body {
  tell(message: ToWorker): void;
  /** Stop the code wherever it is. Returns false if nothing can. */
  stop(): boolean;
}

/** Start a worker. It calls `hear` only after this has returned. */
export type Hire = (hear: (message: FromWorker) => void) => Body;

/** Runs the jobs of one worker until its place closes, and rejects with the reason. */
export type Work = (place: Place) => Promise<void>;

class Seat implements Place {
  readonly #tell: (message: FromWorker) => void;
  readonly #frames: Uint8Array[] = [];
  readonly #ended = new AbortController();
  #wake = (): void => {};

  constructor(tell: (message: FromWorker) => void) {
    this.#tell = tell;
  }

  get closed(): AbortSignal {
    return this.#ended.signal;
  }

  open(hello: Uint8Array, farewell: Uint8Array): void {
    this.#tell({ kind: "open", hello, farewell });
  }

  send(frame: Uint8Array): void {
    this.#tell({ kind: "frame", frame });
  }

  working(busy: boolean): void {
    this.#tell({ kind: "working", busy });
  }

  async receive(): Promise<Uint8Array> {
    for (;;) {
      // Nothing can answer a frame that is still here after the end.
      this.closed.throwIfAborted();
      const frame = this.#frames.shift();
      if (frame) return frame;
      await new Promise<void>((resolve) => {
        this.#wake = resolve;
      });
    }
  }

  hear(message: ToWorker): void {
    if (message.kind === "frame") this.#frames.push(message.frame);
    else this.#ended.abort(message.error);
    this.#wake();
  }

  /** Do the work, and say how it ended. */
  async occupy(work: Work): Promise<void> {
    let error: unknown;
    try {
      await work(this);
    } catch (failure) {
      error = failure;
    }
    this.#tell({ kind: "finished", error });
  }
}

/** Run the worker in this thread. Nothing can stop it if it hangs. */
export function inline(work: Work): Hire {
  return (hear) => {
    const seat = new Seat(hear);
    queueMicrotask(() => void seat.occupy(work));
    return { tell: (message) => seat.hear(message), stop: () => false };
  };
}

/** Run each worker in a thread of its own, which begins with this file. */
export function threads(entry: string | URL): Hire {
  return (hear) => {
    const { port1: port, port2 } = new MessageChannel();
    const thread = new Thread(entry, {
      argv: process.argv.slice(2),
      workerData: { [PORT]: port2 },
      transferList: [port2],
    });
    let finished = false;
    const finish = (error: unknown): void => {
      if (finished) return;
      finished = true;
      port.close();
      void thread.terminate();
      hear({ kind: "finished", error });
    };
    port.on("message", (message: FromWorker) => {
      if (message.kind === "finished") finish(message.error);
      else if (!finished) hear(message);
    });
    // An error that nobody caught ends its thread, and the other ones go on.
    thread.on("error", finish);
    thread.on("exit", (code) => finish(new Error(`the thread of a worker ended with code ${code}`)));
    return {
      tell: (message) => port.postMessage(message),
      stop: () => {
        finished = true;
        port.close();
        void thread.terminate();
        return true;
      },
    };
  };
}

/** Whether a process has started this thread to run a worker. */
export function isWorkerThread(): boolean {
  return !isMainThread && portOf(workerData) !== undefined;
}

/** Be the worker that this thread is for. It never returns, because the process ends the thread. */
export async function occupyThread(work: Work): Promise<never> {
  const port = portOf(workerData);
  if (!port) throw new Error("this thread is not for a worker");
  const seat = new Seat((message) => {
    try {
      port.postMessage(message);
    } catch (error) {
      // An error can hold something that no other thread can have.
      if (message.kind !== "finished") throw error;
      const { stack = String(message.error) } = message.error instanceof Error ? message.error : {};
      port.postMessage({ ...message, error: new Error(stack) });
    }
  });
  port.on("message", (message: ToWorker) => seat.hear(message));
  await seat.occupy(work);
  return new Promise<never>(() => {});
}

function portOf(data: unknown): MessagePort | undefined {
  if (typeof data !== "object" || data === null) return undefined;
  const port: unknown = (data as Record<string, unknown>)[PORT];
  return port instanceof MessagePort ? port : undefined;
}
