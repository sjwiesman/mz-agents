#!/usr/bin/env bash
# Compile the API, the example and the tests with the JDK alone, then run the tests.
#   JAVA_HOME      the JDK to use. Otherwise the one on the PATH
#   JAVA_RELEASE   the release to compile for. Otherwise that of the JDK
set -euo pipefail
cd "$(dirname "$0")"

bin="${JAVA_HOME:+$JAVA_HOME/bin/}"
flags=(-Xlint:all -Werror)
if [[ -n "${JAVA_RELEASE:-}" ]]; then
    flags+=(--release "$JAVA_RELEASE")
fi

out=build/tests
rm -rf "$out"
"${bin}javac" -version

"${bin}javac" "${flags[@]}" -d "$out/api" api/module-info.java api/com/materialize/workflows/*.java
# The example sees the compiled API only, as a named module.
"${bin}javac" "${flags[@]}" -p "$out/api" -d "$out/example" example/module-info.java example/shipping/*.java
"${bin}javac" "${flags[@]}" -cp "$out/api:$out/example" -d "$out/test" test/com/materialize/workflows/*.java
"${bin}javadoc" -quiet -Xdoclint:all -Werror -d "$out/doc" \
    api/module-info.java api/com/materialize/workflows/*.java

"${bin}java" -cp "$out/api:$out/example:$out/test" com.materialize.workflows.Tests

# Run the example from the module path, where the SDK can only reach what the example exports.
"${bin}java" -p "$out/api:$out/example" -m example.shipping/shipping.ExportDeclarations > "$out/shipping.json"
echo "exported $out/shipping.json"
