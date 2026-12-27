// A runtime that a test plays by hand, on a real socket. It speaks the packets of one worker process.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { join, resolve } from "node:path";
import type { Duplex } from "node:stream";
import protobuf from "protobufjs";

// The tests run from build/test.
const PROTO = resolve(import.meta.dirname, "../../../proto");
const root = new protobuf.Root();
root.resolvePath = (_, path) => join(PROTO, path);
root.loadSync(["mz_workflows_contracts/protocol/packet.proto", "mz_workflows_contracts/protocol/runtime.proto"]);
const Packet = root.lookupType("mz_workflows_contracts.protocol.Packet");
const Frame = root.lookupType("mz_workflows_contracts.protocol.Frame");
const PIECE = 64 << 10;

export const LEFT = 1;
export const REFUSED = 2;
export const FULL = 3;
export const FAILED = 4;

/** What a worker said. Only the end of a worker has no frame. */
export interface Said {
  readonly worker: number;
  readonly message: string;
}

/** The runtime's side of one connection. */
export class Runtime {
  readonly #socket: Duplex;
  readonly #said: Said[] = [];
  readonly #partial = new Map<number, Uint8Array[]>();
  #unread = Buffer.alloc(0);
  #wake = (): void => {};
  #epoch = 0;
  readonly closed: Promise<unknown>;

  constructor(socket: Duplex) {
    this.#socket = socket;
    this.closed = once(socket, "close");
    socket.on("error", () => {});
    socket.on("data", (data: Buffer) => this.#read(data));
  }

  /** Wait until each of these workers has said this, whatever else they say. Every message counts once. */
  async all(message: string, ...workers: number[]): Promise<void> {
    const missing = new Set(workers);
    while (missing.size > 0) {
      const index = this.#said.findIndex((said) => said.message === message && missing.has(said.worker));
      if (index >= 0) {
        for (const { worker } of this.#said.splice(index, 1)) missing.delete(worker);
        continue;
      }
      const { promise, resolve: wake, reject } = Promise.withResolvers<void>();
      this.#wake = wake;
      const timer = setTimeout(() => reject(new Error(`no ${message} from ${[...missing]}`)), 15_000);
      await promise.finally(() => clearTimeout(timer));
    }
  }

  /** Everything that nobody waited for. */
  get rest(): readonly Said[] {
    return this.#said;
  }

  invoke(worker: number, fn: string, args: object): void {
    const epoch = ++this.#epoch;
    const invoke = { owner: `${fn}:${epoch}`, fn, args: JSON.stringify(args) };
    const frame = Frame.encode(Frame.fromObject({ assignment: { slot: worker, epoch }, invoke })).finish();
    for (let start = 0; start < frame.length; start += PIECE) {
      const more = start + PIECE < frame.length;
      this.#send({ worker, data: { piece: frame.subarray(start, start + PIECE), ...(more ? { more } : {}) } });
    }
  }

  end(worker: number, cause: number, reason: string): void {
    this.#send({ worker, end: { cause, reason } });
  }

  close(code = 1000): void {
    this.#write(0x88, Buffer.from([code >> 8, code & 0xff]));
  }

  /** Drop the connection without a word. */
  cut(): void {
    this.#socket.destroy();
  }

  #send(packet: object): void {
    this.#write(0x82, Buffer.from(Packet.encode(Packet.fromObject(packet)).finish()));
  }

  #write(head: number, payload: Buffer): void {
    const long = payload.length > 125;
    const header = Buffer.alloc(long ? 10 : 2);
    header[0] = head;
    header[1] = long ? 127 : payload.length;
    if (long) header.writeBigUInt64BE(BigInt(payload.length), 2);
    this.#socket.write(Buffer.concat([header, payload]));
  }

  #read(data: Buffer): void {
    this.#unread = Buffer.concat([this.#unread, data]);
    for (;;) {
      const [head, second] = this.#unread;
      if (head === undefined || second === undefined) return;
      const short = second & 0x7f;
      const start = short === 126 ? 4 : short === 127 ? 10 : 2;
      if (this.#unread.length < start) return;
      const length =
        short === 126 ? this.#unread.readUInt16BE(2) : short === 127 ? Number(this.#unread.readBigUInt64BE(2)) : short;
      if (this.#unread.length < start + 4 + length) return;
      const mask = this.#unread.subarray(start, start + 4);
      const payload = Buffer.from(this.#unread.subarray(start + 4, start + 4 + length));
      this.#unread = this.#unread.subarray(start + 4 + length);
      for (const [i, byte] of payload.entries()) payload[i] = byte ^ (mask[i % 4] ?? 0);
      // The other end answers a close, and then the connection is over.
      if ((head & 0xf) === 8) {
        this.close();
        this.#socket.end();
        return;
      }
      this.#hear(Packet.toObject(Packet.decode(payload), { oneofs: true }) as Received);
    }
  }

  #hear(packet: Received): void {
    const { worker } = packet;
    let message = "end";
    if (packet.kind === "open") {
      message = kindOf(packet.open);
    } else if (packet.kind === "data") {
      const { piece = Buffer.alloc(0), more = false } = packet.data;
      const pieces = this.#partial.get(worker) ?? [];
      pieces.push(piece);
      this.#partial.set(worker, pieces);
      if (more) return;
      this.#partial.delete(worker);
      message = kindOf(Buffer.concat(pieces));
    }
    this.#said.push({ worker, message });
    this.#wake();
  }
}

type Received = { readonly worker: number } & (
  | { readonly kind: "open"; readonly open: Uint8Array }
  | { readonly kind: "data"; readonly data: { readonly piece?: Uint8Array; readonly more?: boolean } }
  | { readonly kind: "end" }
);

function kindOf(frame: Uint8Array): string {
  const { message } = Frame.toObject(Frame.decode(frame), { oneofs: true });
  assert.equal(typeof message, "string");
  return message;
}

/** Play the runtime for the first connection to the address that `client` gets. */
export async function play(
  script: (runtime: Runtime) => Promise<void>,
  client: (address: string) => Promise<void>,
): Promise<void> {
  const server = createServer();
  const { promise: played, resolve: done, reject } = Promise.withResolvers<void>();
  server.on("upgrade", (request, socket) => {
    const accept = createHash("sha1")
      .update(`${request.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\nSec-WebSocket-Protocol: mz-workflows.process.1\r\n\r\n`,
    );
    script(new Runtime(socket)).then(done, (error: unknown) => {
      socket.destroy();
      reject(error);
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(typeof address === "object" && address);
  try {
    // A script that failed says more than what its worker made of it.
    const served = client(`ws://127.0.0.1:${address.port}`);
    await Promise.all([played, served.catch(() => {})]);
    await served;
  } finally {
    server.close();
  }
}
