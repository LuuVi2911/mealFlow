#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
for service in user order payment restaurant delivery notification; do
  docker compose --env-file "${MEALFLOW_ENV_FILE:-.env}" exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
    --create --if-not-exists --topic "mealflow.${service}.events.v1" --partitions 3 --replication-factor 1
done
