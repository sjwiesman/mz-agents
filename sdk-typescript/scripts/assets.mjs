// Writes the assets that the compiled core.js reads from its own directory:
//
//   mz_sdk_ffi.wasm   the Rust core
//   wire.json         the protobufjs descriptor of its messages
//
//     node scripts/assets.mjs [DIRECTORY...]
//
// A directory is relative to the package, and the default is dist/internal. MZ_SDK_WASM names another
// module file. This runs in the repository only, and the published package contains its output.
import { copyFileSync, mkdirSync, writeFileSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import protobuf from "protobufjs";

const PACKAGE = resolve(import.meta.dirname, "..");
const REPOSITORY = resolve(PACKAGE, "..");
const WASM =
  process.env.MZ_SDK_WASM ||
  join(REPOSITORY, "sdk-core/target/wasm32-unknown-unknown/release/mz_sdk_ffi.wasm");

const root = new protobuf.Root();
root.resolvePath = (_, path) => (isAbsolute(path) ? path : join(REPOSITORY, "proto", path));
root.loadSync([
  join(REPOSITORY, "sdk-core/proto/host.proto"),
  join(REPOSITORY, "sdk-core/proto/expansion.proto"),
  "mz_workflows_contracts/application.proto",
  "mz_workflows_contracts/rules.proto",
  // Only the test kit reads network frames. A worker passes them through.
  "mz_workflows_contracts/protocol/runtime.proto",
]);
// A reference to a missing type fails here and not in the application of a user.
root.resolveAll();
const descriptor = `${JSON.stringify(root.toJSON())}\n`;

const directories = process.argv.slice(2);
for (const directory of directories.length ? directories : ["dist/internal"]) {
  const target = resolve(PACKAGE, directory);
  mkdirSync(target, { recursive: true });
  copyFileSync(WASM, join(target, "mz_sdk_ffi.wasm"));
  writeFileSync(join(target, "wire.json"), descriptor);
}
