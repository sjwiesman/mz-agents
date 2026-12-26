// Holds a seat for as long as its request exists. sdk-java/example/shipping/Holds.java builds the same
// artifact and takes the same arguments.
//
//     node sdk-typescript/build/examples/holds.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/holds.js ARTIFACT WS_URL    serve it
import { writeFile } from "node:fs/promises";
import { Refused, action, application, serve, t, view, workflow } from "../src/index.js";
import { main, readArtifact } from "./cli.js";

export const Request = t.record({ id: t.text });

export const requests = view("app.requests", { key: "id", row: Request });

/** Reserves a seat. The receipt is its name. */
export const reserve = action("reserve", {
  target: Request,
  receipt: t.text,
  key: "id",
  timeoutMs: 10_000,
  undoable: true,
});

export const hold = workflow("hold", { over: requests, output: t.text, maintains: [reserve] });

export const definition = application("holds-1", hold);

/** Bind the code. */
export function holds() {
  return definition
    .bindings()
    .bind(hold, async (ctx, request) => {
      try {
        return await ctx.maintain(reserve, request);
      } catch (error) {
        if (error instanceof Refused) return "refused";
        throw error;
      }
    })
    .bind(reserve, {
      apply: (_ctx, request) => `seat-${request.id}`,
      undo: (ctx, receipt) => {
        if (receipt !== `seat-${ctx.key}`) throw new Error("the receipt is for another seat");
      },
    });
}

if (import.meta.main) {
  await main(async (path, address) => {
    if (!path) throw new Error("usage: holds.js ARTIFACT [WS_URL]");
    const { artifact } = definition.build();
    if (address) await serve(holds(), await readArtifact(path, artifact), address);
    else await writeFile(path, artifact);
  });
}
