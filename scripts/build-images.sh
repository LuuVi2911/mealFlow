#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tag="${MEALFLOW_IMAGE_TAG:-dev}"
if [[ $# -eq 0 ]]; then
    set -- api-gateway user-service order-service payment-service restaurant-service delivery-service notification-service search-service
fi
for service in "$@"; do
    case "$service" in
        api-gateway|user-service|order-service|order-query-service|payment-service|restaurant-service|delivery-service|notification-service|search-service) ;;
        *) echo "Unknown service: $service" >&2; exit 2 ;;
    esac
    docker build --build-arg "SERVICE=$service" --tag "mealflow/$service:$tag" .
done
