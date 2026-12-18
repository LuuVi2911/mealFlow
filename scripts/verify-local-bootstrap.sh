#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
services=(user order payment restaurant delivery notification search)
modules=(api-gateway user-service order-service payment-service restaurant-service delivery-service notification-service search-service)
env_file=${MEALFLOW_ENV_FILE:-.env}
compose=(docker compose --env-file "$env_file")

[[ -f go.work && -f compose.yaml && -f .env.example ]] || {
    echo "F01: required workspace, Compose configuration or environment template is missing" >&2
    exit 1
}
for module in "${modules[@]}"; do
    [[ -f "$module/go.mod" && -d "$module/cmd/$module" ]] || {
        echo "F01: missing module or executable: $module" >&2
        exit 1
    }
done

"${compose[@]}" config --quiet
"${compose[@]}" --profile postgres --profile kafka up -d --wait --wait-timeout 180
./scripts/bootstrap-local-db.sh

# The only secret values used here are already present in the owning DB container.
for service in "${services[@]}"; do
    "${compose[@]}" exec -T "$service-db" sh -eu -c '
        export PGPASSWORD="$MEALFLOW_DB_PASSWORD"
        actual=$(psql -X -h 127.0.0.1 -U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -At -c "SELECT current_user")
        [ "$actual" = "$MEALFLOW_DB_USER" ]
        [ "$actual" != "$POSTGRES_USER" ]
        [ "$(psql -X -h 127.0.0.1 -U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -At -c "SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname = current_user")" = f ]
        if psql -X -h 127.0.0.1 -U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -c "BEGIN; CREATE TABLE public.f01_forbidden (id integer); ROLLBACK;" >/dev/null 2>&1; then
            echo "runtime role unexpectedly owns schema" >&2
            exit 1
        fi
    '
    echo "F01: $service runtime identity and restricted role verified"
done

# Cross-database credentials must be denied by the next independent server.
for i in "${!services[@]}"; do
    service=${services[$i]}
    next=${services[$(( (i + 1) % ${#services[@]} ))]}
    next_db=$("${compose[@]}" exec -T "$next-db" sh -c 'printf "%s" "$POSTGRES_DB"')
    "${compose[@]}" exec -T "$service-db" sh -eu -c '
        export PGPASSWORD="$MEALFLOW_DB_PASSWORD" PGCONNECT_TIMEOUT=5
        pg_isready -q -h "$1-db" -d "$2"
        if psql -X -h "$1-db" -U "$MEALFLOW_DB_USER" -d "$2" -At -c "SELECT 1" >/dev/null 2>&1; then
            echo "cross-service authentication unexpectedly succeeded" >&2
            exit 1
        fi
    ' sh "$next" "$next_db"
done
"${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list >/dev/null

for module in "${modules[@]}"; do
    (cd "$module" && GOWORK=off go test -count=1 -v -run '^TestModuleSmoke$' ./...)
done
echo "F01-AC1 passed: seven runtime identities, cross-service denial, broker, eight module smoke tests"
