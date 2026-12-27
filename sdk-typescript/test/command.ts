// The shop as a program with the commands of the SDK.
import { runCommandLine } from "../src/cli.js";
import { bindings, shop } from "./shop.js";

await runCommandLine(shop, bindings);
