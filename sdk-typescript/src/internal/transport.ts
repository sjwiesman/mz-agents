// The connection between a worker and the runtime. It carries complete binary messages in both directions
// and does not read them.
import { setTimeout as delay } from "node:timers/promises";

const NORMAL = 1000;
const GOING_AWAY = 1001;
const CLOSE_LIMIT_MS = 5_000;

export interface Connection {
  /** Queue a message. After the connection has closed this has no effect. */
  send(frame: Uint8Array): void;
  /** The next message. The worker asks for one at a time. */
  receive(): Promise<Uint8Array>;
  /** Aborts when the connection closes, with a ConnectionClosed as the reason. */
  readonly closed: AbortSignal;
}

export class ConnectionClosed extends Error {
  override readonly name = "ConnectionClosed";
  readonly code: number;
  readonly reason: string;

  constructor(code: number, reason: string) {
    super(`the connection closed with code ${code}${reason && `, ${reason}`}`);
    this.code = code;
    this.reason = reason;
  }

  /** Whether the other end closed the connection on purpose. */
  get isNormal(): boolean {
    return this.code === NORMAL || this.code === GOING_AWAY;
  }
}

/** A connection over the WebSocket of Node. */
export class SocketConnection implements Connection {
  readonly #socket: InstanceType<typeof WebSocket>;
  readonly #messages: unknown[] = [];
  readonly #ended = new AbortController();
  #wake = (): void => {};

  /** Connect, or reject with a ConnectionClosed. */
  static async open(address: string | URL): Promise<SocketConnection> {
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const connection = new SocketConnection(new WebSocket(address), resolve, reject);
    await promise;
    return connection;
  }

  private constructor(
    socket: InstanceType<typeof WebSocket>,
    opened: () => void,
    failed: (error: ConnectionClosed) => void,
  ) {
    this.#socket = socket;
    socket.binaryType = "arraybuffer";
    socket.addEventListener("open", () => opened());
    socket.addEventListener("message", (event) => {
      this.#messages.push(event.data);
      this.#wake();
    });
    // A close also follows each error.
    socket.addEventListener("close", ({ code, reason }) => {
      const error = new ConnectionClosed(code, reason);
      this.#ended.abort(error);
      failed(error);
      this.#wake();
    });
  }

  get closed(): AbortSignal {
    return this.#ended.signal;
  }

  send(frame: Uint8Array): void {
    this.#socket.send(frame);
  }

  async receive(): Promise<Uint8Array> {
    for (;;) {
      // Nothing can answer a message that is still here after the close.
      this.closed.throwIfAborted();
      if (this.#messages.length > 0) {
        const data = this.#messages.shift();
        if (!(data instanceof ArrayBuffer)) throw new Error("the runtime sent a text message");
        return new Uint8Array(data);
      }
      await new Promise<void>((resolve) => {
        this.#wake = resolve;
      });
    }
  }

  /** Send what is queued and close. It waits a limited time for the other end. */
  async close(): Promise<void> {
    if (this.closed.aborted) return;
    const closed = new Promise<void>((resolve) => {
      this.closed.addEventListener("abort", () => resolve(), { once: true });
    });
    this.#socket.close(NORMAL);
    await Promise.race([closed, delay(CLOSE_LIMIT_MS, undefined, { ref: false })]);
  }
}
