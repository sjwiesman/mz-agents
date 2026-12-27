// The grants of a function, a loop or a tool.
import type { Grants } from "../definitions.js";

/** Complete and freeze the grants among some options. */
export function grantsFrom(options: Partial<Grants>): Grants {
  const grants: Grants = {
    reads: list(options.reads),
    calls: list(options.calls),
    observes: list(options.observes),
    commits: list(options.commits),
    maintains: list(options.maintains),
    loops: list(options.loops),
    agents: list(options.agents),
  };
  return Object.freeze(grants);
}

/** The fields that `Function` and the `Grants` of an expansion share. The core adds the ranges of loops. */
export function declareGrants({ reads, calls, observes, commits, maintains, loops, agents }: Grants): object {
  return {
    views: names(reads.filter(({ kind }) => kind === "view")),
    outputs: names(reads.filter(({ kind }) => kind !== "view")),
    calls: names([...calls, ...loops, ...agents]),
    observes: names(observes),
    maintain: names(maintains),
    commit: names(commits),
  };
}

/** Every definition that the grants name. */
export function granted(grants: Grants): readonly Grants[keyof Grants][number][] {
  const { reads, calls, observes, commits, maintains, loops, agents } = grants;
  return [...reads, ...calls, ...observes, ...commits, ...maintains, ...loops, ...agents];
}

export function names(definitions: readonly { readonly name: string }[]): readonly string[] {
  return definitions.map(({ name }) => name);
}

function list<T>(items: readonly T[] = []): readonly T[] {
  return Object.freeze([...items]);
}
