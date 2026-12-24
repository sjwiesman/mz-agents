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

rm -rf build
"${bin}java" -version 2>&1 | head -n 1

"${bin}javac" "${flags[@]}" -d build/api api/module-info.java api/com/materialize/workflows/*.java
# The example sees the compiled API only, as a named module.
"${bin}javac" "${flags[@]}" -p build/api -d build/example example/module-info.java example/shipping/*.java
"${bin}javac" "${flags[@]}" -cp build/api:build/example -d build/test test/com/materialize/workflows/*.java
"${bin}javadoc" -quiet -Xdoclint:all -Werror -d build/doc \
    api/module-info.java api/com/materialize/workflows/*.java

"${bin}java" -cp build/api:build/example:build/test com.materialize.workflows.Tests

# Run the example from the module path, where the SDK can only reach what the example exports.
"${bin}java" -p build/api:build/example -m example.shipping/shipping.ExportDeclarations > build/shipping.json
echo "exported build/shipping.json"
