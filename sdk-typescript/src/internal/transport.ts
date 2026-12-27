// The two ends of the connection to the runtime: what one worker sees of it, and the socket of its process.
import { setTimeout as delay } from "node:timers/promises";

const NORMAL = 1000;
const GOING_AWAY = 1001;
const CLOSE_LIMIT_MS = 5_000;
const SUBPROTOCOL = "mz-workflows.process.1";

// Workers take turns before a message is in the socket, and not after that. So little waits there.
const BUFFER_LIMIT = 256 << 10;

export interface Connection {
  /** Queue a message. After the connection has closed this has no effect. */
  send(frame: Uint8Array): void;
  /** The next message. The worker asks for one at a time. */
  receive(): Promise<Uint8Array>;
  /** Aborts when the connection closes, with a ConnectionClosed as the reason. */
  readonly closed: AbortSignal;
}

/** A connection whose other end also learns how the worker is doing. */
export interface Place extends Connection {
  /** Say hello with the first frame. The second one asks for no more jobs, whenever somebody sends it. */
  open(hello: Uint8Array, farewell: Uint8Array): void;
  /** A job begins, or it has ended well and its last messages follow. */
  working(busy: boolean): void;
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

/** The connection of a worker process, over the WebSocket of Node. */
export class ProcessSocket {
  readonly #socket: InstanceType<typeof WebSocket>;
  readonly #closed = Promise.withResolvers<void>();

  /**
   * Connect, or reject with a ConnectionClosed. After that `received` gets each message, and `lost` gets the
   * reason once nothing more can come.
   */
  static async open(
    address: string | URL,
    received: (message: Uint8Array) => void,
    lost: (error: Error) => void,
  ): Promise<ProcessSocket> {
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const socket = new WebSocket(address, SUBPROTOCOL);
    socket.binaryType = "arraybuffer";
    socket.addEventListener("open", () => resolve());
    socket.addEventListener("message", ({ data }) => {
      if (data instanceof ArrayBuffer) received(new Uint8Array(data));
      else lost(new Error("the runtime sent a text message"));
    });
    const connection = new ProcessSocket(socket);
    // A close also follows each error.
    socket.addEventListener("close", ({ code, reason }) => {
      const error = new ConnectionClosed(code, reason);
      connection.#closed.resolve();
      lost(error);
      reject(error);
    });
    await promise;
    if (socket.protocol !== SUBPROTOCOL) {
      await connection.close();
      throw new Error("the runtime is older than this worker");
    }
    return connection;
  }

  private constructor(socket: InstanceType<typeof WebSocket>) {
    this.#socket = socket;
  }

  /** Whether it takes another message now. Nothing tells when that changes. */
  get hasRoom(): boolean {
    return this.#socket.bufferedAmount < BUFFER_LIMIT;
  }

  send(message: Uint8Array): void {
    this.#socket.send(message);
  }

  /** Send what is queued and close. It waits a limited time for the other end. */
  async close(): Promise<void> {
    this.#socket.close(NORMAL);
    const limit = new AbortController();
    const late = delay(CLOSE_LIMIT_MS, undefined, { signal: limit.signal }).catch(() => {});
    await Promise.race([this.#closed.promise, late]);
    limit.abort();
  }
}
