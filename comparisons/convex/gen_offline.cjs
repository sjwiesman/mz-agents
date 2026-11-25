// Writes convex/_generated without a deployment (`npx convex codegen` needs one
// to analyse components), from convex's own templates: `node gen_offline.cjs`.
const fs = require("fs"), path = require("path");
const root = __dirname;
const T = (f) => require(path.join(root, "node_modules/convex/dist/cjs/cli/codegen_templates", f));
const dir = path.join(root, "convex");
const mods = fs.readdirSync(dir).filter((f) => f.endsWith(".ts") && !f.endsWith(".test.ts") && !["schema.ts", "convex.config.ts"].includes(f)).map((f) => f.replace(/\.ts$/, ""));
const out = path.join(dir, "_generated"); fs.mkdirSync(out, { recursive: true });
let api = T("api.js").apiCodegen(mods.map((m) => m + ".ts"), { useTypeScript: true }).TS;
api = api.replace('import { anyApi } from "convex/server";', 'import { anyApi, componentsGeneric } from "convex/server";');
api += `
export const components = componentsGeneric() as unknown as {
  workflow: import("@convex-dev/workflow/_generated/component.js").ComponentApi<"workflow">;
};
`;
fs.writeFileSync(path.join(out, "api.ts"), api);
fs.writeFileSync(path.join(out, "server.ts"), T("server.js").serverCodegen({ useTypeScript: true }).TS);
fs.writeFileSync(path.join(out, "dataModel.ts"), `/* Generated data model types (offline). */
import type { DataModelFromSchemaDefinition, DocumentByName, TableNamesInDataModel, SystemTableNames } from "convex/server";
import type { GenericId } from "convex/values";
import schema from "../schema.js";
export type TableNames = TableNamesInDataModel<DataModel>;
export type Doc<TableName extends TableNames> = DocumentByName<DataModel, TableName>;
export type Id<TableName extends TableNames | SystemTableNames> = GenericId<TableName>;
export type DataModel = DataModelFromSchemaDefinition<typeof schema>;
`);
console.log(mods);
