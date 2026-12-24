#!/usr/bin/env bash
# Build everything with build.sh, which lists the settings, then check the Javadoc and run the tests.
# The tests of the native core need the release build of sdk-core, and are skipped without it.
set -euo pipefail
cd "$(dirname "$0")"

bin="${JAVA_HOME:+$JAVA_HOME/bin/}"
release=(${JAVA_RELEASE:+--release "$JAVA_RELEASE"})
"${bin}javac" -version
built="$(bash build.sh)"
{ read -r classes; read -r libs; } <<< "$built"
out=build/tests
rm -rf "$out"

path="$classes/api:$classes/example:$classes/worker:$libs/*"
"${bin}javac" -Xlint:all -Werror ${release[@]+"${release[@]}"} -cp "$path" -d "$out/test" \
    test/com/materialize/workflows/*.java
"${bin}javadoc" -quiet -Xdoclint:all -Werror -p "$libs" \
    --patch-module com.materialize.workflows="$classes/api" -d "$out/doc" \
    api/module-info.java api/com/materialize/workflows/*.java

native=()
for library in ../sdk-core/target/release/libmz_sdk_ffi.{dylib,so}; do
    if [[ -f "$library" ]]; then
        native=(-Dcom.materialize.workflows.library="$PWD/$library")
    fi
done
"${bin}java" --enable-native-access=ALL-UNNAMED ${native[@]+"${native[@]}"} -cp "$out/test:$path" \
    com.materialize.workflows.Tests

# Run the example from the module path, where the SDK can only reach what the example exports.
"${bin}java" -p "$classes/api:$classes/example:$libs" -m example.shipping/shipping.ExportDeclarations \
    > "$out/shipping.json"
echo "exported $out/shipping.json"
