#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
docker compose --env-file "${MEALFLOW_ENV_FILE:-.env}" exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic mealflow.restaurant.events.v1 --partitions 3 --replication-factor 1
