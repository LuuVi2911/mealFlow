#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../order-service"
GOWORK=off go test -count=1 -v -run '^TestPaymentReconciliation$' ./...
