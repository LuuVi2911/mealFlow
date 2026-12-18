#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../contracts"
GOWORK=off go test -count=1 -v -run '^TestEventFixtures$' ./events/v1
