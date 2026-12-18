# MealFlow

MealFlow is a Go food delivery backend for the thesis demonstration. See the [high-level design](01-mealflow-high-level-design.md), [low-level design](02-mealflow-low-level-design.md), [order lifecycle](04-mealflow-order-lifecycle-v2.md) and [implementation specification](03-mealflow-implementation-spec.md).

## Local development

Install Go 1.27.5, Docker with Compose v2, Make and OpenSSL. Each of the eight services has its own Go module. Go workspace support allows editing them together. `make tools` installs pinned sqlc and golang-migrate tools (when needed).

Create private local credentials once. The helper preserves any existing `.env` and generates a distinct admin and runtime identity for every stateful service.

```bash
./scripts/init-local-env.sh
docker compose --env-file .env config --quiet
```

Start only the dependencies required by a step. For example, User uses its own database at host port 5433 by default.

```bash
docker compose --env-file .env up -d --wait user-db
./scripts/bootstrap-local-db.sh user
```

The bootstrap command creates the runtime role and grants it table and sequence access, including objects added by admin-owned migrations. Services must connect with their own runtime credentials. The local admin credentials are for bootstrap and migrations. An initialized database keeps its original passwords; maintain those credentials or explicitly rotate the role.

| Dependency | Compose profile / service | Default host port |
|---|---|---|
| User PostgreSQL | `postgres` / `user-db` | 5433 |
| Order PostgreSQL | `postgres` / `order-db` | 5434 |
| Payment PostgreSQL | `postgres` / `payment-db` | 5435 |
| Restaurant PostgreSQL | `postgres` / `restaurant-db` | 5436 |
| Delivery PostgreSQL | `postgres` / `delivery-db` | 5437 |
| Notification PostgreSQL | `postgres` / `notification-db` | 5438 |
| Search PostgreSQL | `postgres` / `search-db` | 5439 |
| Kafka | `kafka` / `kafka` | 9092 |
| Kafka UI | `kafka-ui` / `kafka-ui` | 8085 |
| Elasticsearch | `elasticsearch` / `elasticsearch` | 9200 |

Host applications use `127.0.0.1` and the mapped ports. Containers use the service DNS name and container ports (PostgreSQL 5432, Kafka `kafka:29092`, Elasticsearch 9200). Local infrastructure is bound to loopback. Keep the synthetic development credentials private.

```bash
docker compose --env-file .env --profile kafka up -d --wait
docker compose --env-file .env --profile kafka-ui up -d --wait
docker compose --env-file .env --profile elasticsearch up -d --wait
```

Run the foundation acceptance check, or run the module checks without any database dependencies at this stage.

```bash
docker compose --env-file .env config --quiet
./scripts/verify-local-bootstrap.sh
make check
```

`make format` formats all modules when intentionally requested. `make check` checks formatting, tests and vet independently within each service module. Stop local dependencies with `docker compose --env-file .env stop user-db kafka` and preserve volumes.

See the [spec progress tracker](docs/spec-progress.md), [local manual testing guide](docs/local-manual-testing.md), and [contribution rules](contribution.md) before implementing a step.
