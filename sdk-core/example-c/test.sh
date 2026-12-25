#!/bin/sh
# Compile the example with strict warnings and run it against a built library. This needs a C compiler
# and no network. MZ_SDK_LIB_DIR names the directory of the library. CC, CFLAGS and LDFLAGS are honored.
set -eu

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
lib=${MZ_SDK_LIB_DIR:-$here/../target/release}
lib=$(CDPATH='' cd -- "$lib" && pwd)
if [ ! -f "$lib/libmz_sdk_ffi.so" ] && [ ! -f "$lib/libmz_sdk_ffi.dylib" ]; then
  echo "no libmz_sdk_ffi shared library in $lib" >&2
  exit 1
fi

out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

# CFLAGS and LDFLAGS hold several words, so they stay unquoted.
# shellcheck disable=SC2086
${CC:-cc} -std=c11 -Wall -Wextra -Wpedantic -Wconversion -Wshadow -Wstrict-prototypes -Werror \
  ${CFLAGS:-} -I "$here/../ffi/include" "$here/main.c" -o "$out/example" \
  -L "$lib" -lmz_sdk_ffi ${LDFLAGS:-}

LD_LIBRARY_PATH="$lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
DYLD_LIBRARY_PATH="$lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
  "$out/example"
