#!/bin/sh
# Cargo caches builds. Test inputs and outputs go in temporary directories.
set -eu
umask 077
cd -P "$(dirname "$0")"
export PYTHONDONTWRITEBYTECODE=1
unset PYTHONOPTIMIZE
command -v python3 >/dev/null 2>&1 && python3 -c 'import sys; sys.exit(sys.version_info < (3,11))' || {
    echo "Install Python 3.11 or later, then retry ./check.sh." >&2
    exit 1
}
if [ -z "${BACE_BIN:-}" ]; then
    command -v cargo >/dev/null 2>&1 || {
        echo "Install stable Rust with Cargo. You can still run ./bace bench --check to audit the published table." >&2
        exit 1
    }
    echo "Building with the pinned Rust dependencies. The first build can take a few minutes."
    if [ -z "${BACE_PROGRAM:-}${BACE_HARNESS:-}" ]; then
        target=${CARGO_TARGET_DIR:-"$PWD/benchmarks/target"}
        cargo build --quiet --release --locked --manifest-path benchmarks/Cargo.toml \
            --features full-fast,compare-wire,cold-advice,parallel-restore \
            --target-dir "$target" --bin bace --bin bace-bench
        target=$(cd -P "$target" && pwd)
        export BACE_PROGRAM="$target/release/bace" BACE_HARNESS="$target/release/bace-bench"
    fi
fi
./bace bench --check >/dev/null
echo "Benchmark arithmetic passed."
python3 -B benchmarks/smoke.py
python3 -B benchmarks/compatibility.py
python3 -B benchmarks/placement_checks.py
python3 -B benchmarks/order_checks.py
if [ -z "${BACE_BIN:-}" ]; then
    python3 -B benchmarks/flow_checks.py
fi
