#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
compose=(docker compose --env-file "${MEALFLOW_ENV_FILE:-.env}")
if [[ $# -eq 0 ]]; then
    set -- user order payment restaurant delivery notification search
fi

for service in "$@"; do
    case "$service" in
        user|order|payment|restaurant|delivery|notification|search) ;;
        *) echo "Unknown stateful service: $service" >&2; exit 2 ;;
    esac
    "${compose[@]}" exec -T "$service-db" sh -eu -c '
        [ "$POSTGRES_USER" != "$MEALFLOW_DB_USER" ]
        [ "$POSTGRES_PASSWORD" != "$MEALFLOW_DB_PASSWORD" ]
        export PGPASSWORD="$POSTGRES_PASSWORD"
        exec psql -X -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -q
    ' < "$(dirname "$0")/bootstrap-runtime-role.sql"
    "${compose[@]}" exec -T "$service-db" sh -eu -c '
        export PGPASSWORD="$MEALFLOW_DB_PASSWORD"
        psql -X -h 127.0.0.1 -U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -At -c "SELECT 1" >/dev/null
    '
    echo "Runtime role ready for $service"
done
