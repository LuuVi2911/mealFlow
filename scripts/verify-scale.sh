#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 1 && ( $1 == X02 || $1 == X03 || $1 == X04 || $1 == X07 || $1 == X08 || $1 == X11 ) ]] || { echo "Usage: $0 X02|X03|X04|X07|X08|X11" >&2; exit 2; }
unset MEALFLOW_TEST_KAFKA_BROKERS
export GOWORK=off
if [[ $1 != X02 ]]; then
    check() {
        local output
        output=$(cd "$1" && go test -count=1 -v -run "^$3$" "$2" 2>&1) || {
            printf '%s\n' "$output" >&2
            exit 1
        }
        grep -E '^--- PASS: |Validated .*Kafka facts' <<< "$output"
        grep -q "^--- PASS: $3 " <<< "$output"
        if grep -q -- '--- SKIP:' <<< "$output"; then exit 1; fi
    }
    if [[ $1 == X08 ]]; then
        check api-gateway ./internal/api TestOrderQueryCanary
        check order-query-service ./internal/projection TestFreshnessWindow
        check order-query-service ./internal/projection TestProjectionReplay
        check order-service ./cmd/order-service TestArchiveWorkerCutover
        exec python3 -B scripts/verify_order_query_cutover.py
    fi
    if [[ $1 == X07 ]]; then
        check contracts ./events/v1 TestEventFixtures
        check order-service ./internal/repository TestViewPublication
        check order-query-service ./internal/projection TestProjectionReplay
        exec python3 -B scripts/verify_order_query.py
    fi
    if [[ $1 == X04 || $1 == X11 ]]; then
        check contracts ./events/v1 TestEventFixtures
        check api-gateway ./internal/api TestGatewayPolicy
        check delivery-service ./cmd/delivery-service TestDeliveryIntake
        check delivery-service ./internal/application TestDispatchContention
        check delivery-service ./internal/application TestOfferConsentAndExpiry
        check delivery-service ./internal/application TestDriverFulfilment
        check notification-service ./internal/application TestDriverStatusStream
        check notification-service ./internal/application TestRetentionReplay
        if [[ $1 == X11 ]]; then
            check api-gateway ./internal/api TestGatewayIndependentConcurrencyCaps
            check api-gateway ./internal/api TestGatewayTimeout
            check notification-service ./internal/api TestStreamWriteDeadline
            check notification-service ./internal/application TestStreamReaderGroupsQueuedCursors
            check notification-service ./internal/application TestNotificationStreamReplay
        fi
        exec python3 -B scripts/verify_driver_stream.py
    fi
    check restaurant-service ./internal/api TestKitchenRecoveryLookup
    check delivery-service ./cmd/delivery-service TestDeliveryRecoveryLookup
    check order-service ./internal/repository TestSagaMigration
    check order-service ./internal/api TestDraftCreationReplay
    check order-service ./internal/api TestDraftQuote
    check order-service ./internal/api TestCheckoutIdempotency
    check order-service ./internal/application TestPaymentReconciliation
    check order-service ./internal/application TestSagaRecovery
    check order-service ./internal/application TestOrderLifecycleReplay
    check restaurant-service ./internal/api TestKitchenTransitionRace
    check delivery-service ./internal/application TestOfferConsentAndExpiry
    check delivery-service ./internal/application TestDriverFulfilment
    exit 0
fi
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
