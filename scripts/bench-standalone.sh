#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
temp=$(mktemp -d)
pid=""
cleanup() {
    if [[ -n "$pid" ]]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
    rm -rf "$temp"
}
trap cleanup EXIT
for fsync in always second os; do
    NEXUS_REQUIRE_AUTH=0 NEXUS_FSYNC="$fsync" python -m nexuskv.main --state "$temp/$fsync" standalone --http-port 13000 --tcp-port 16380 >"$temp/$fsync.log" 2>&1 &
    pid=$!
    for try in {1..60}; do
        if curl -fsS http://127.0.0.1:13000/health/ready >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
    done
    curl -fsS http://127.0.0.1:13000/health/ready >/dev/null
    python benchmarks/load.py --out "benchmarks/results/standalone-$fsync" --http http://127.0.0.1:13000 --port 16380 --pid "$pid" --durability "$fsync" "$@"
    kill "$pid"
    wait "$pid" || [[ "$?" == 143 ]]
    pid=""
done
