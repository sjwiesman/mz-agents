#!/usr/bin/env bash
# Connect the worker in example/shipping to a runtime, and serve until it closes the connection. Its
# scripted carrier appends the operation ID of each booking to the log.
#   sdk-java/ship.sh <artifact-path> <websocket-address> <log-path>
# It needs the release build of sdk-core. build.sh lists the other settings.
set -euo pipefail
exec "$(dirname "$0")/launch.sh" example.shipping/shipping.ShippingWorker "$@"
