#!/usr/bin/env bash
# Connect the worker in worker/traces to a runtime, and serve until it closes the connection.
#   sdk-java/run.sh <artifact-path> <websocket-address>
# It needs the release build of sdk-core. build.sh lists the other settings.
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
    -p "$classes/api:$classes/worker:$libs" -m example.traces/traces.TracesWorker "$@"
