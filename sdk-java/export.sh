#!/usr/bin/env bash
# Write the artifact of the application in example/shipping, and print its fingerprint.
#   sdk-java/export.sh <artifact-path>
# It needs the release build of sdk-core. build.sh lists the other settings.
set -euo pipefail
if [[ $# -ne 1 ]]; then
    echo "usage: $0 <artifact-path>" >&2
    exit 2
fi
exec "$(dirname "$0")/launch.sh" example.shipping/shipping.ExportDeclarations --artifact "$@"
