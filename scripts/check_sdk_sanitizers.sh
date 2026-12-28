#!/usr/bin/env bash
# Run the unit tests of the C ABI and a fuzzed corpus of real sessions under AddressSanitizer.
#
#   rustup toolchain install nightly-2026-09-02 --profile minimal
#   bash scripts/check_sdk_sanitizers.sh
#
# This never installs a toolchain. SANITIZER_TOOLCHAIN names another nightly. MZ_SDK_FUZZ_SEED and
# MZ_SDK_FUZZ_CASES choose the corpus, as in sdk-core/tests/test_resilience.py.
#
# Linux has to detect leaks. macOS checks them only if the sanitizer of the toolchain can, and says so
# if it cannot.
set -euo pipefail
cd "$(dirname "$0")/.."

toolchain=${SANITIZER_TOOLCHAIN:-nightly-2026-09-02}
export RUSTUP_AUTO_INSTALL=0
installed=$(rustup toolchain list)
if ! grep -q "^$toolchain" <<<"$installed"; then
    echo "The toolchain $toolchain is missing. Run rustup toolchain install $toolchain --profile minimal" >&2
    exit 1
fi
target=$(rustc "+$toolchain" -vV | sed -n 's/^host: //p')

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# The expected outputs come from the optimized library without a sanitizer.
if [[ ${MZ_SDK_PREBUILT:-0} != 1 ]]; then
    cargo build --manifest-path sdk-core/Cargo.toml --locked --release -p mz-sdk-ffi
fi
PYTHONPATH=. uv run --locked python sdk-core/tests/test_resilience.py "$scratch/corpus.bin"

# With an explicit target, the flags do not reach build scripts and procedural macros.
sanitized() {
    ASAN_OPTIONS="detect_leaks=$1:halt_on_error=1" \
        MZ_SDK_CORPUS="$scratch/corpus.bin" \
        RUSTFLAGS="-Zsanitizer=address -Cforce-frame-pointers=yes" \
        CARGO_TARGET_DIR=sdk-core/target/sanitizer \
        cargo "+$toolchain" test --manifest-path sdk-core/Cargo.toml --locked -p mz-sdk-ffi --target "$target" "${@:2}"
}

# The adapter leaks the payload of each panic that it contains, and these tests panic on purpose.
sanitized 0 --lib

# A test that leaks has to fail, or the silence of LeakSanitizer below would mean nothing.
leaks=1
sanitized 1 --lib -- --ignored --exact tests::replay::unreleased_outputs_leak >"$scratch/leak.log" 2>&1 || true
if ! grep -q 'LeakSanitizer: detected memory leaks' "$scratch/leak.log"; then
    if [[ $(uname) != Darwin ]]; then
        cat "$scratch/leak.log" >&2
        echo "LeakSanitizer did not report a deliberate leak" >&2
        exit 1
    fi
    leaks=0
fi

sanitized "$leaks" --lib -- --ignored --exact --nocapture tests::replay::recorded_calls_give_the_same_outputs | tee "$scratch/replay.log"
grep -q "replayed .* calls" "$scratch/replay.log"
if ((leaks)); then
    echo "AddressSanitizer found no memory errors and no leaks on $target"
else
    echo "AddressSanitizer found no memory errors on $target. LEAKS WERE NOT CHECKED, run this on Linux for those"
fi
