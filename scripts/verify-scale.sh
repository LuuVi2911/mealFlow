#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 1 && $1 == X02 ]] || { echo "Usage: $0 X02" >&2; exit 2; }
unset MEALFLOW_TEST_KAFKA_BROKERS
export GOWORK=off
cd order-service
for test in TestRetryWindow TestInboxMigration TestDeferredEvent TestOrderLifecycleReplay; do
    case "$test" in
        TestDeferredEvent) package=messaging ;;
        TestInboxMigration) package=repository ;;
        *) package=application ;;
    esac
    output=$(go test -count=1 -v -run "^${test}$" "./internal/$package" 2>&1) || {
        printf '%s\n' "$output" >&2
        exit 1
    }
    grep -E '^--- PASS: |storage loss offset=|redrive claim' <<< "$output"
    grep -q "^--- PASS: $test " <<< "$output"
    if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
done
cd ../payment-service
output=$(go test -count=1 -v -run '^TestPaymentRedrive$' ./cmd/payment-service 2>&1) || {
    printf '%s\n' "$output" >&2
    exit 1
}
grep -E '^--- PASS: TestPaymentRedrive |poison offset' <<< "$output"
grep -q '^--- PASS: TestPaymentRedrive ' <<< "$output"
if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
cd ../restaurant-service
output=$(go test -count=1 -v -run '^TestKitchenRedrive$' ./internal/application 2>&1) || {
    printf '%s\n' "$output" >&2
    exit 1
}
grep -E '^--- PASS: TestKitchenRedrive |poison offset' <<< "$output"
grep -q '^--- PASS: TestKitchenRedrive ' <<< "$output"
if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
cd ../delivery-service
output=$(go test -count=1 -v -run '^TestDeliveryRedrive$' ./cmd/delivery-service 2>&1) || {
    printf '%s\n' "$output" >&2
    exit 1
}
grep -E '^--- PASS: TestDeliveryRedrive |poison offset' <<< "$output"
grep -q '^--- PASS: TestDeliveryRedrive ' <<< "$output"
if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
cd ../notification-service
output=$(go test -count=1 -v -run '^TestNotificationRedrive$' ./internal/application 2>&1) || {
    printf '%s\n' "$output" >&2
    exit 1
}
grep -E '^--- PASS: TestNotificationRedrive |poison offset' <<< "$output"
grep -q '^--- PASS: TestNotificationRedrive ' <<< "$output"
if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
cd ../search-service
output=$(go test -count=1 -v -run '^TestSearchRedrive$' ./internal/application 2>&1) || {
    printf '%s\n' "$output" >&2
    exit 1
}
grep -E '^--- PASS: TestSearchRedrive |poison offset' <<< "$output"
grep -q '^--- PASS: TestSearchRedrive ' <<< "$output"
if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
