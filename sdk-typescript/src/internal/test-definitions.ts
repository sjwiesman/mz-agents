// Finds the definitions behind the names that the core uses, for the test kit.
//
// The interfaces name only the properties that the kit uses, so every definition with these properties
// fits, whatever its name, grants and options are.
import type { AnyAgent, AnySaga, AnyViewAgent } from "../advanced.js";
import type { AnyAction, Definition } from "../definitions.js";
import type { Type } from "../schema.js";

interface Named<Kind extends string> {
  readonly kind: Kind;
  readonly name: string;
}

export interface ViewSource<Row = unknown> extends Named<"view"> {
  readonly row: Type<Row>;
}

/** An action or an allocation. */
export interface Change<Target = unknown, Receipt = unknown> extends Named<"action"> {
  readonly target: Type<Target>;
  readonly receipt: Type<Receipt>;
}

export interface InputFunction<Input = unknown, Output = unknown> extends Named<"compute"> {
  readonly input: Type<Input>;
  readonly output: Type<Output>;
}

/** A workflow or a decision. */
export interface RowFunction<Kind extends string, Row = unknown, Output = unknown> extends Named<Kind> {
  readonly over: ViewSource<Row>;
  readonly output: Type<Output>;
}

/** A decision that publishes a list, whose items other functions read by key. */
export interface PageSource<Item = unknown> extends RowFunction<"decision", unknown, readonly Item[]> {
  readonly page: object;
}

export interface Question<Input = unknown, Output = unknown> extends Named<"observable"> {
  readonly input: Type<Input>;
  readonly output: Type<Output>;
}

export type ModelSource = Named<"model">;

/** A function that the runtime runs for each row of a view. */
export type AnyRowFunction = RowFunction<"workflow"> | RowFunction<"decision"> | AnySaga | AnyViewAgent;

/** What a function can read by key. */
export type ReadSource = ViewSource | AnyRowFunction;

/** What a test can run. */
export type Runnable = InputFunction | AnyRowFunction;

/** Index the application's registered objects once, including dependencies of nested functions. */
export class Catalog {
  readonly #known = new Set<object>();
  readonly #sources = new Map<string, ReadSource>();
  readonly #actions = new Map<string, AnyAction>();
  readonly #questions = new Map<string, Question | ModelSource>();

  constructor(definitions: Iterable<Definition>) {
    for (const definition of definitions) {
      this.#known.add(definition);
      const { name } = definition;
      switch (definition.kind) {
        case "view":
          this.#sources.set(name, definition);
          break;
        case "action":
          this.#actions.set(name, definition);
          break;
        case "observable":
        case "model":
          this.#questions.set(name, definition);
          break;
        case "workflow":
        case "decision":
        case "saga":
          this.#sources.set(`@${name}`, definition);
          break;
        case "agent":
          if (isViewAgent(definition)) this.#sources.set(`@${name}`, definition);
          break;
      }
    }
  }

  check(definition: Named<string>): void {
    if (!this.#known.has(definition)) {
      throw new TypeError(`${definition.kind} ${definition.name} does not belong to the application`);
    }
  }

  action(name: string): AnyAction {
    return found(this.#actions.get(name), name);
  }

  source(name: string): ReadSource {
    return found(this.#sources.get(name), name);
  }

  question(name: string): Question | ModelSource {
    return found(this.#questions.get(name), name);
  }
}

function isViewAgent(agent: AnyAgent): agent is AnyViewAgent {
  return agent.over !== undefined;
}

function found<T>(definition: T | undefined, name: string): T {
  if (!definition) throw new TypeError(`unknown definition ${name}`);
  return definition;
}
