#!/usr/bin/env bash
# Enable blind retractions only on the requested local test container.
set -euo pipefail
container=${1:?expected a Materialize container ID or name}
psql=(docker exec "$container" psql -X -v ON_ERROR_STOP=1 -h localhost -p 6877 -U mz_system materialize)
for _ in {1..90}; do
    if "${psql[@]}" -c 'SELECT 1' >/dev/null 2>&1; then
        exec "${psql[@]}" -c 'ALTER SYSTEM SET enable_repeat_row = true'
    fi
    sleep 1
done
echo "Materialize did not start in $container" >&2
exit 1
