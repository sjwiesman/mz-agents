// How a request of a tool can fail besides a refused or unknown action.

/**
 * Tells the model why its call cannot work. The run goes on, and the model reads the message.
 *
 *     throw new ToolError(`There is no zone ${zone}.`);
 *
 * A request in a tool rejects with it if the run cannot make the request, for example because it has already
 * asked for the same key with another target.
 */
export class ToolError extends Error {
  override readonly name = "ToolError";
}

/** The core refused a request because of a mistake in the application. The model cannot correct it. */
export class Misuse extends Error {
  override readonly name = "Misuse";
}
