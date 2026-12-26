// The command line of the examples that pair with sdk-java/example/shipping.
import { writeFile } from "node:fs/promises";
import { type Application, type Bindings, serve } from "../src/index.js";
import { main, readArtifact } from "./cli.js";

/**
 * Write the artifact if a path is the only argument. With an address too, serve the artifact at that path.
 * `bind` runs only to serve, so an export needs no clients or credentials.
 */
export async function exportOrServe(definition: Application, bind: () => Bindings): Promise<void> {
  await main(async (path, address) => {
    if (!path) throw new Error("usage: ARTIFACT [WS_URL]");
    const { artifact } = definition.build();
    if (address) await serve(bind(), await readArtifact(path, artifact), address);
    else await writeFile(path, artifact);
  });
}
