// What the commands of the examples share.
import { readFile } from "node:fs/promises";

type Command = (...args: (string | undefined)[]) => Promise<void>;

/**
 * Run a command with the arguments of this process and exit, with status 1 after an error. The exit is
 * explicit because a handler that timed out can still be busy.
 */
export async function main(command: Command): Promise<void> {
  try {
    await command(...process.argv.slice(2));
  } catch (error) {
    console.error(error);
    process.exit(1);
  }
  process.exit(0);
}

/** Read an installed artifact. It has to be the one that this code builds. */
export async function readArtifact(path: string, expected: Uint8Array): Promise<Uint8Array> {
  const artifact = await readFile(path);
  if (!artifact.equals(expected)) {
    throw new Error("the artifact is not the one that this application builds");
  }
  return artifact;
}
