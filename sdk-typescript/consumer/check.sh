#!/usr/bin/env bash
# Install the packed SDK in a project outside the repository, compile a strict consumer against it and run
# that consumer against Materialize and DDIR.
#
# It needs the output of `npm run build`, and the setup of the live checks in
# tests/conformance/embedded/README.md. npm downloads the dependencies of the consumer.
set -euo pipefail
source="$(cd "$(dirname "$0")" && pwd)"
sdk="$(dirname "$source")"
repository="$(dirname "$sdk")"

if [[ ! -f "$sdk/dist/index.js" ]]; then
    echo "$sdk/dist/index.js is missing: run npm run build in $sdk first" >&2
    exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
consumer="$work/consumer"
mkdir -p "$consumer/examples"
cp "$source"/{package.json,tsconfig.json,inventory.ts,types.ts,offline.ts} "$consumer/"

# Compile the very same examples against the package's public declarations.
for example in "$sdk"/examples/*.ts; do
    sed 's|"../src/index.js"|"@materialize/workflows"|g' "$example" > "$consumer/examples/$(basename "$example")"
done

# The consumer compiles with the versions that the SDK uses.
version() {
    node -p 'require(process.argv[1]).devDependencies[process.argv[2]]' "$sdk/package.json" "$1"
}
typescript="$(version typescript)"
node_types="$(version @types/node)"

(cd "$sdk" && npm pack --ignore-scripts --silent --pack-destination "$work" > /dev/null)
cd "$consumer"
npm install --ignore-scripts --no-audit --no-fund \
    "$work"/materialize-workflows-*.tgz "typescript@$typescript" "@types/node@$node_types"
node_modules/.bin/tsc

# The package loads its own module. A worker that reads this variable fails.
export MZ_SDK_WASM="$work/missing.wasm"
for example in shipping holds reminders providers returns advice dispatch; do
    node "build/examples/$example.js" "$work/$example.pb"
    test -s "$work/$example.pb"
done
node build/inventory.js "$work/inventory.pb"
node build/offline.js
test -s "$work/inventory.pb"
echo "the installed package built the inventory artifact"

cd "$repository"
uv run --locked python -m tests.conformance.embedded.typescript_inventory \
    "$consumer/build/inventory.js" "$work/inventory.pb"
