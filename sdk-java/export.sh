#!/usr/bin/env bash
# Write the artifact of the application in example/shipping, and print its fingerprint.
#   sdk-java/export.sh <artifact-path>
# It needs the release build of sdk-core. build.sh lists the other settings.
set -euo pipefail
if [[ $# -ne 1 ]]; then
    echo "usage: $0 <artifact-path>" >&2
    exit 2
fi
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
    -p "$classes/api:$classes/example:$libs" -m example.shipping/shipping.ExportDeclarations --artifact "$1"
