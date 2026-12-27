// Stands in for the worker in tests of a single function. It has no tests itself.
import assert from "node:assert/strict";
import { Core } from "../src/internal/core.js";
import type { Host } from "../src/internal/host.js";
import type { Resume } from "../src/internal/wire.js";

/** Gives each question the next of these replies, and like the worker allows one request at a time. */
export class ScriptedHost implements Host {
  readonly core = new Core();
  /** The operations that the function asked for, in order and without a token. */
  readonly asked: object[] = [];
  readonly #replies: Partial<Resume>[];
  #pending: string | undefined;

  constructor(...replies: Partial<Resume>[]) {
    this.#replies = replies;
  }

  async ask(input: object): Promise<Resume> {
    assert.notEqual(this.#pending, undefined, "a question outside a request");
    this.asked.push(input);
    const reply = this.#replies.shift();
    assert.ok(reply, `no reply is left for ${JSON.stringify(input)}`);
    return { token: "1", results: [], ...reply };
  }

  async request<T>(what: string, run: () => Promise<T>): Promise<T> {
    assert.equal(this.#pending, undefined, `${what} during another request`);
    this.#pending = what;
    try {
      return await run();
    } finally {
      this.#pending = undefined;
    }
  }
}
