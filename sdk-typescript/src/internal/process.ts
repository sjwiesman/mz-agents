// The connection of a worker process, and who works there.
//
// The runtime ends a worker with a cause, which decides what happens here.
//
//   left               it had asked for that. Nobody takes its place
//   full               another worker tries later
//   failed, expired    another worker takes its place after a pause. If that goes on and no job ends, the
//                      process drains and fails, so that whoever supervises it notices
//   refused            no other worker of this process would do better. It drains and fails
//
// To drain, every worker asks for leave and finishes its job.
import { Core } from "./core.js";
import type { Body, FromWorker, Hire } from "./seat.js";
import { ConnectionClosed, ProcessSocket } from "./transport.js";
import type { LinkOutput, Over } from "./wire.js";

/** The runtime accepts no more from one process. */
export const MAX_WORKERS = 1024;

/** How long the place of a worker stays empty after a failure, or if the runtime had no room for it. */
const PAUSE_MS = 1_000;
const FULL_MS = 10_000;
/** How long jobs may go on when nobody can hear their answers any more. */
const GRACE_MS = 10_000;
/** How long to wait before looking again whether a full socket has room. */
const ROOM_MS = 2;

/** What the process knows of one worker. */
class Member {
  body!: Body;
  /** The number that the link gave it, or 0 before its hello. */
  number = 0;
  farewell: Uint8Array | undefined;
  /** Whether it was there from the start. If the first ones cannot work, no other one will. */
  readonly initial: boolean;
  busy = false;
  /** It has to go once its job is done. */
  leaving = false;
  /** The runtime has ended it, or nobody can hear it any more. */
  over = false;
  /** Its code has ended. */
  finished = false;

  constructor(initial: boolean) {
    this.initial = initial;
  }
}

export class WorkerProcess {
  readonly #address: string | URL;
  readonly #workers: number;
  readonly #start: Hire;
  readonly #stop: AbortSignal | undefined;

  readonly #link = new Core().link();
  #socket: ProcessSocket | undefined;
  readonly #members = new Set<Member>();
  readonly #numbered = new Map<number, Member>();
  readonly #timers = new Set<NodeJS.Timeout>();
  #waiting = false;

  /** The first worker has said hello, or none will. */
  readonly #ready = Promise.withResolvers<void>();
  readonly #ended = Promise.withResolvers<void>();
  #changed = (): void => {};
  /** How many workers failed since a job ended well, and why the last one did. */
  #failures = 0;
  #last: unknown;
  #draining = false;
  #done = false;
  /** Why this process fails. */
  #error: { readonly error: unknown } | undefined;
  #lost: Error | undefined;

  constructor(address: string | URL, workers: number, start: Hire, stop?: AbortSignal) {
    this.#address = address;
    this.#workers = workers;
    this.#start = start;
    this.#stop = stop;
  }

  /** Serve until everybody has left or an idle runtime closes the connection normally. Any other end rejects. */
  async run(): Promise<void> {
    const drain = (): void => this.#drain();
    let interrupted = false;
    try {
      for (let i = 0; i < this.#workers; i++) this.#hire(true);
      if (this.#stop?.aborted) drain();
      else this.#stop?.addEventListener("abort", drain, { once: true });
      // Without a hello there is no reason to connect.
      await this.#ready.promise;
      if (!this.#done) await this.#connect();
      await this.#ended.promise;
    } finally {
      this.#stop?.removeEventListener("abort", drain);
      interrupted = [...this.#members].some(({ busy, over, finished }) => busy && !over && !finished);
      await this.#dismiss();
      await this.#socket?.close();
      this.#link.close();
    }
    if (this.#error) throw this.#error.error;
    // A runtime that stops closes an idle connection normally, and then nothing has gone wrong.
    const lost = this.#lost;
    if (lost && (interrupted || !(lost instanceof ConnectionClosed && lost.isNormal))) throw lost;
  }

  // The socket

  async #connect(): Promise<void> {
    const lose = (error: Error): void => this.#lose(error);
    try {
      this.#socket = await ProcessSocket.open(this.#address, (message) => this.#receive(message), lose);
      this.#write();
    } catch (error) {
      lose(error as Error);
    }
  }

  #lose(error: Error): void {
    this.#lost ??= error;
    this.#end();
  }

  #end(): void {
    this.#done = true;
    this.#ready.resolve();
    this.#ended.resolve();
  }

  #step(input: object): LinkOutput {
    const output = this.#link.step(input);
    if (output.output === "broken") this.#lose(new Error(`the connection is broken: ${output.broken}`));
    return output;
  }

  #receive(message: Uint8Array): void {
    if (this.#done) return;
    const output = this.#step({ received: message });
    switch (output.output) {
      case "frame": {
        const { worker, frame = new Uint8Array() } = output.frame;
        this.#member(worker).body.tell({ kind: "frame", frame });
        break;
      }
      case "failed":
        this.#member(output.failed).body.tell({ kind: "end", error: new Error("the runtime sent too long a frame") });
        break;
      case "over": {
        const member = this.#member(output.over.worker);
        this.#numbered.delete(output.over.worker);
        this.#over(member, output.over);
        break;
      }
      default:
    }
    // It can have given credit.
    this.#write();
  }

  #member(number: number): Member {
    const member = this.#numbered.get(number);
    if (!member) throw new Error(`the core named worker ${number}, who is not here`);
    return member;
  }

  /** Give the socket what the workers have to send, as far as it has room. */
  #write(): void {
    const socket = this.#socket;
    if (!socket || this.#waiting) return;
    while (!this.#done && socket.hasRoom) {
      const output = this.#step({ next: {} });
      if (output.output !== "message") return;
      socket.send(output.message.data);
    }
    if (this.#done) return;
    this.#waiting = true;
    this.#later(ROOM_MS, () => {
      this.#waiting = false;
      this.#write();
    });
  }

  // What the workers say

  #hear(member: Member, message: FromWorker): void {
    if (message.kind === "finished") this.#finished(member, message.error);
    if (this.#done || member.over || member.finished) return;
    switch (message.kind) {
      case "open": {
        const output = this.#step({ open: message.hello });
        if (output.output !== "opened") return;
        member.number = output.opened;
        member.farewell = message.farewell;
        this.#numbered.set(member.number, member);
        if (member.leaving) this.#send(member, message.farewell);
        this.#ready.resolve();
        break;
      }
      case "frame":
        this.#send(member, message.frame);
        break;
      case "working":
        member.busy = message.busy;
        if (!message.busy) this.#failures = 0;
        break;
      default:
    }
    this.#write();
  }

  #send(member: Member, frame: Uint8Array): void {
    if (this.#step({ send: { worker: member.number, frame } }).output === "failed") {
      member.body.tell({ kind: "end", error: new Error("a frame is too long") });
    }
  }

  /** The code of a worker has ended, with an error unless the process has ended it. */
  #finished(member: Member, error: unknown): void {
    member.finished = true;
    if (member.over) {
      this.#members.delete(member);
      this.#changed();
    } else if (member.number) {
      this.#last = error;
      console.error("a worker failed", error);
      // What it said before goes out first. The runtime answers, and that frees its place.
      this.#step({ end: member.number });
      this.#write();
    } else {
      member.over = true;
      this.#members.delete(member);
      if (member.initial) {
        this.#error ??= { error };
        this.#end();
      } else {
        this.#last = error;
        console.error("a worker did not start", error);
        this.#replace(member);
        this.#settle();
      }
    }
  }

  // Who works here

  #hire(initial: boolean): void {
    const member = new Member(initial);
    this.#members.add(member);
    member.body = this.#start((message) => this.#hear(member, message));
  }

  #over(member: Member, { cause, reason = "" }: Over): void {
    member.over = true;
    if (member.finished) this.#members.delete(member);
    else member.body.tell({ kind: "end", error: new Error(`the runtime ended the worker: ${reason}`) });
    switch (cause) {
      case "CAUSE_LEFT":
        break;
      case "CAUSE_REFUSED":
        this.#fail(new Error(`the runtime refused the worker: ${reason}`));
        break;
      case "CAUSE_FULL":
        console.error(`the runtime has no room for another worker: ${reason}. Trying again later`);
        this.#later(FULL_MS, () => this.#succeed(member));
        break;
      default:
        if (reason) console.error(`the runtime ended a worker: ${reason}`);
        this.#replace(member);
    }
    this.#settle();
  }

  #replace(member: Member): void {
    this.#failures++;
    // One slow service can hit all of them at once.
    if (this.#failures > 2 * this.#workers) {
      this.#fail(new Error(`${this.#failures} workers failed one after the other`, { cause: this.#last }));
    } else {
      this.#later(PAUSE_MS, () => this.#succeed(member));
    }
  }

  /** Hire another worker in place of this one, which has had its time to clean up. */
  #succeed(member: Member): void {
    this.#dispose(member);
    if (this.#draining) return;
    const hung = [...this.#members].filter(({ over, finished }) => over && !finished).length;
    if (hung >= this.#workers) this.#fail(new Error(`${hung} workers do not stop`));
    else this.#hire(false);
  }

  #dispose(member: Member): void {
    if (!member.finished && member.body.stop()) {
      member.finished = true;
      this.#members.delete(member);
    }
  }

  #later(delay: number, action: () => void): void {
    const timer = setTimeout(() => {
      this.#timers.delete(timer);
      if (!this.#done) action();
    }, delay);
    this.#timers.add(timer);
  }

  #fail(error: Error): void {
    this.#error ??= { error };
    this.#drain();
  }

  /** Let every worker finish its job, and hire nobody. The connection ends with the last one. */
  #drain(): void {
    if (this.#draining) return;
    this.#draining = true;
    for (const member of this.#members) {
      member.leaving = true;
      // One that has not opened yet asks as soon as it does.
      if (member.farewell && !member.over && !member.finished) this.#send(member, member.farewell);
    }
    this.#write();
    this.#settle();
  }

  #settle(): void {
    if (this.#draining && [...this.#members].every(({ over }) => over)) this.#end();
  }

  /**
   * Nobody can hear the workers any more. This tells them, and gives those with a job some time to end it. Then
   * it stops the threads, and gives up on code that nothing can stop.
   */
  async #dismiss(): Promise<void> {
    this.#done = true;
    for (const timer of this.#timers) clearTimeout(timer);
    const error = this.#lost ?? new Error("the process is stopping");
    const waited = new Set<Member>();
    for (const member of this.#members) {
      if (member.finished) this.#members.delete(member);
      else if (!member.over) {
        member.over = true;
        if (member.number) waited.add(member);
        member.body.tell({ kind: "end", error });
      }
    }
    const gone = new Promise<void>((resolve) => {
      this.#changed = () => {
        if (![...waited].some((member) => this.#members.has(member))) resolve();
      };
      this.#changed();
    });
    await within(GRACE_MS, gone);
    for (const member of this.#members) this.#dispose(member);
  }
}

/** Wait for this, but no longer than the limit. */
export async function within(limit: number, work: Promise<unknown>): Promise<void> {
  const { promise: late, resolve } = Promise.withResolvers<void>();
  const timer = setTimeout(resolve, limit);
  try {
    await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
}
