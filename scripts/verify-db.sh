#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 1 && $1 == X05 ]] || { echo "Usage: $0 X05" >&2; exit 2; }
export GOWORK=off

check() {
    local output
    output=$(cd "$1" && go test -count=1 -v -run "^$3$" "$2" 2>&1) || {
        printf '%s\n' "$output" >&2
        return 1
    }
    printf '%s\n' "$output" | grep -E '(^--- PASS: |held=|replayed offset|sessions=)'
    grep -q "^--- PASS: $3 " <<< "$output"
    if grep -q -- '--- SKIP:' <<< "$output"; then return 1; fi
}

check dbpool . TestBudget
for owner in user order restaurant payment delivery notification search; do
    echo "$owner"
    check "$owner-service" ./internal/repository TestPoolAdmission
done
check order-service ./cmd/order-service TestOrderPoolBudget
check order-service ./cmd/order-service TestOrderPoolOverlap
check order-service ./internal/api TestOrderPoolSaturation
check payment-service ./cmd/payment-service TestPaymentPoolOffset
