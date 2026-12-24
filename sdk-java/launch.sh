#!/usr/bin/env bash
# Run an example with the locally built SDK and the native library.
#   JAVA_CONSUMER   maven or gradle, to run the shipping example as release.sh built it from the packages
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
java=("${JAVA_HOME:+$JAVA_HOME/bin/}java" --illegal-native-access=deny)

# The packaged SDK finds its native library in the platform jar.
case "${JAVA_CONSUMER:-}" in
    "") ;;
    maven)
        target="$here/build/release/maven/target"
        main="${1#*/}"
        shift
        exec "${java[@]}" --enable-native-access=ALL-UNNAMED -cp "$target/shipping.jar:$target/lib/*" "$main" "$@"
        ;;
    gradle)
        exec "${java[@]}" --enable-native-access=com.materialize.workflows \
            -p "$here/build/release/gradle/build/install/shipping/lib" -m "$@"
        ;;
    *)
        echo "JAVA_CONSUMER is maven or gradle, not $JAVA_CONSUMER" >&2
        exit 2
        ;;
esac

built="$(bash "$here/build.sh")"
{ read -r classes; read -r libs; } <<< "$built"
case "$(uname -s)" in
    Darwin) library=libmz_sdk_ffi.dylib ;;
    *) library=libmz_sdk_ffi.so ;;
esac

exec "${java[@]}" --enable-native-access=com.materialize.workflows \
    -Dcom.materialize.workflows.library="$here/../sdk-core/target/release/$library" \
    -p "$classes/api:$classes/example:$classes/worker:$libs" -m "$@"
