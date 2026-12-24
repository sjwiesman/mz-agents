#!/usr/bin/env bash
# Connect the worker in worker/traces to a runtime, and serve until it closes the connection.
#   sdk-java/run.sh <artifact-path> <websocket-address>
# It needs the release build of sdk-core. build.sh lists the other settings.
set -euo pipefail
exec "$(dirname "$0")/launch.sh" example.traces/traces.TracesWorker "$@"
