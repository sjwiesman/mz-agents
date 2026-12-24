#!/usr/bin/env bash
# Run an example with the locally built SDK and the native library.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"

built="$(bash "$here/build.sh")"
{ read -r classes; read -r libs; } <<< "$built"
case "$(uname -s)" in
    Darwin) library=libmz_sdk_ffi.dylib ;;
    *) library=libmz_sdk_ffi.so ;;
esac

exec "${JAVA_HOME:+$JAVA_HOME/bin/}java" \
    --enable-native-access=com.materialize.workflows --illegal-native-access=deny \
    -Dcom.materialize.workflows.library="$here/../sdk-core/target/release/$library" \
    -p "$classes/api:$classes/example:$classes/worker:$libs" -m "$@"
