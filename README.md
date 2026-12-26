# MealFlow

MealFlow is a Go food delivery backend for a thesis demonstration.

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

Run the foundation acceptance check and module checks. User integration tests use disposable PostgreSQL containers and the local Kafka broker. Provision the User event topic and keep Docker running.

```bash
docker compose --env-file .env config --quiet
./scripts/verify-local-bootstrap.sh
./scripts/bootstrap-user-topic.sh
make check
```

`make format` formats all modules when intentionally requested. `make check` checks formatting, tests, vet and compilation independently within each service module. Stop local dependencies with `docker compose --env-file .env stop user-db kafka` and preserve volumes.

## PostgreSQL pool budgets

Set each service's peak process count in the shell before launching the stack.
For example, `ORDER_PEAK_PROCESSES=2` includes one replacement during restart.
The default is two. Reserve at least four additional connections per primary
for migrations, maintenance and operator commands with `ORDER_JOB_CONNECTIONS`
(default four). Replace `ORDER` with the owning service prefix. Use consistent
values across replicas. The check relies on declared concurrency.

Each process uses up to eight ordinary connections. Order adds up to two
archive connections. Each service except Search reserves one dedicated publisher
session. Startup rejects totals exceeding PostgreSQL's connection limit minus
the greater of 20 or the server's reserved slots. Pool admission waits at most
100 ms within the caller's deadline. Statement and lock timeouts default to
5 s and 1 s respectively. Run `./scripts/verify-db.sh X05` with Docker running
to check saturation, rollback, restart overlap and Kafka replay.

## Run User and Gateway locally

Start PostgreSQL and Kafka, bootstrap the User runtime role and topic, and generate a local JWT key pair:

```bash
docker compose --env-file .env up -d --wait user-db kafka
./scripts/bootstrap-local-db.sh user
./scripts/bootstrap-user-topic.sh
./scripts/generate-local-jwt-keys.sh
```

Configure `USER_MIGRATION_DATABASE_URL` privately with the User database admin credentials and `USER_DATABASE_URL` with the User runtime credentials. These are PostgreSQL connection URLs to the local mapped port. Run migrations using `cd user-service && go run ./cmd/user-service migrate`. For optional synthetic privileged accounts, configure the four invitation token variables `USER_OWNER_INVITATION_TOKEN`, `USER_OWNER_2_INVITATION_TOKEN`, `USER_DRIVER_A_INVITATION_TOKEN`, and `USER_DRIVER_B_INVITATION_TOKEN` with separate private random values of at least 32 bytes, then run `go run ./cmd/user-service seed-invitations` from that module. Keep invitation values private and preserve them if seeding again.

Launch User from its module with `USER_JWT_PRIVATE_KEY_FILE` pointing to the generated `.local/keys/user-private.pem` file. Launch Gateway from its module with `GATEWAY_JWT_PUBLIC_KEY_FILE` pointing to `.local/keys/user-public.pem`.

| Application | Command from its module | Default address |
|---|---|---|
| User | `go run ./cmd/user-service` | `127.0.0.1:8081` |
| Gateway | `go run ./cmd/api-gateway` | `127.0.0.1:8080` |

`USER_KAFKA_BROKERS` defaults to `127.0.0.1:9092`. Registration commits an outbox event locally even during broker downtime. The elected publisher retries pending records after Kafka recovers. Gateway forwards public registration and login requests to User; protected routes require a valid access token and an allowed role. Downstream business services will be implemented in later steps.

## Service images

From the repository root, build all eight runnable images with
`./scripts/build-images.sh`. Set `MEALFLOW_IMAGE_TAG` to a revision tag (the default
is `dev`), or pass individual service names to build a subset. Images use
`mealflow/<service>:<tag>`. The Go toolchain matches the module version and the
build includes the local contracts module. Runtime images contain only the
static service executable and CA bundle, run as UID/GID 65532, and include
embedded timezone data.

Each stateful image starts its server by default or with `serve`. Run its
`migrate` command once using the service's migration database URL before
starting replicas. Gateway requires no database or migration. Inject only the
owning service's runtime environment variables, and mount JWT key files
read-only. Gateway receives the public key alone. Set `<SERVICE>_HTTP_ADDR`
(or `GATEWAY_HTTP_ADDR`) to `0.0.0.0:<port>` for container networking.
Orchestrators should probe `/healthz` and `/readyz` and allow 30 seconds for
SIGTERM shutdown. Use the existing service-specific configuration and seed
commands described above.

Run `./scripts/verify-images.sh` to build and inspect the eight images, start
Gateway and User with an isolated PostgreSQL and Kafka project, verify probes,
register a synthetic account through Gateway, and confirm graceful shutdown
and durable account persistence. The script cleans up its own disposable
resources and never uses your local `.env` or signing keys.

## Local Docker Compose stack

Build and start all eight services with a private Compose project. The launcher
uses the existing infrastructure profiles and generates an opt-in `apps` overlay.
Use the same image tag and directory for subsequent starts.

```bash
export MEALFLOW_IMAGE_TAG="$(git rev-parse --short HEAD)"
./scripts/build-images.sh
python3 -B scripts/local_stack.py start
python3 -B scripts/local_stack.py check
python3 -B scripts/local_stack.py stop
```

The launcher prints the loopback Gateway URL. It waits for the infrastructure,
bootstraps database roles and Kafka topics, runs migrations and seeds, then
probes all eight readiness endpoints. Only Gateway publishes an application port.
The default directory `.local/stack` holds private credentials, JWT keys and the
project identity. Set `MEALFLOW_STACK_DIR` to another private directory for an
independent project. Keep the directory with its volumes. Stopping preserves both.
For host development, continue using the existing Compose infrastructure profiles.

Run `./scripts/verify-local-stack.sh` for the isolated K05 check. It builds and
verifies the images, runs both delivery timelines with the host demo's traffic
settings, restarts the stack and checks persisted records. It removes its own
disposable fixture after verification. Normal startup uses Gateway defaults.

## PostgreSQL plan checks

Run `./scripts/verify-db.sh X09` with Docker, Go and Python 3.10+.
The command creates a network-isolated PostgreSQL 17.6 container, applies each
owner's migrations in a separate transaction, and rolls back each fixture.
It checks generic prepared statements from sqlc on 200 and 100,000 rows,
then runs the Delivery contention and consent tests on disposable adapters.
The first output line names a fresh temporary directory containing JSON plans,
buffer counts, partial index definitions, byte sizes and bulk insert rates.
Copy those reports before temporary files are cleaned up.

| Query | Eligibility and access path |
|---|---|
| LockDueDrafts | DRAFT by expiry and ID |
| GetAvailability, LockAvailability | Primary key for any driver status, including offline |
| LockEligibleDriver | AVAILABLE by zone, availability time and driver ID |
| LockDueDelivery | WAITING_FOR_DRIVER by next match time and ID, excluding pending offers |
| LockDueWaitingDelivery | WAITING_FOR_DRIVER by dispatch deadline and ID, with a pending offer expiry check |
| GetPendingOffer | Unique pending offer by delivery ID |
| LockDueJob | Pending retry and leased expiry indexes, each ordered by due time and ID |
| NextUnpublishedEvent | Unpublished rows by aggregate ID, version and ordinal, prefixed by aggregate kind for Restaurant and Delivery |

The fixture omits unrelated notification and outbox parent records. Insert
rates include synthetic data generation and index writes, exclude those foreign
key checks and commit, and do not estimate application throughput. Compare
runs under the same conditions. Small tables may use sequential scans.

## Local database maintenance

Use PostgreSQL 17 or newer client tools and a private loopback URL in
`<OWNER>_MAINTENANCE_DATABASE_URL`. Create a separate non-superuser login
named `<owner>_maintenance` in lowercase for each primary. Grant CONNECT,
schema USAGE and SELECT only on the owning outbox and diagnostic tables where
present. Notification also needs SELECT on notifications and expirable_displays.
Keep migration credentials separate. The following commands run once.

```bash
python3 -B scripts/maintenance.py order dry-run
python3 -B scripts/maintenance.py order vacuum-status
python3 -B scripts/maintenance.py order index-review
./scripts/verify-db.sh X10
```

Run retention at 02:15 UTC daily and review indexes Sunday at 03:30 UTC.
Scheduling is external. Check the missed-cycle flag, last success under
`.local/maintenance`, WAL delta and skip counts. Outbox coordinates, archive
coverage and replay floors are unavailable locally. Preserve all outboxes,
diagnostics, archives, processed events and commands. Never infer consumption
from publication time alone.

Only the notification owner can grant EXECUTE on
`expire_notification_displays(timestamptz)` to its maintenance role. Leave
this disabled until a backup restore and replay check pass. Then set
`MEALFLOW_RESTORE_REPLAY_VERIFIED=yes` and supply measured free database
volume space in `MEALFLOW_DB_FREE_BYTES`. Run
`python3 -B scripts/maintenance.py notification displays` for one batch of
at most 500 old read displays. The command refuses less than 1 GiB headroom.
It clears only the payload and advances the recipient floor. A stale cursor
must resync from REST. Restore from backup before downgrading expired rows.

Inspect autovacuum, dead tuple trends, long transactions and X09 plans before
considering maintenance. Dead fraction is a table churn indicator, not an
index bloat measurement. Compare index sizes at equal live cardinality. Use
ordinary vacuum and analyze first. Index review never rebuilds automatically.
The X10 test deliberately interrupts a concurrent rebuild only on a fresh
disposable stack, checks the invalid remnant and validates recovery.

## Restaurant standby reads

Run `python3 -B scripts/verify_standby.py` with Docker, Go, Python 3 and PostgreSQL 17 client tools. It creates two disposable PostgreSQL nodes on loopback. The check pauses replay, changes the primary price, verifies the quote, fences the writer and tests promotion after replay catches up.

For a host-run Restaurant service, set `RESTAURANT_STANDBY_DATABASE_URL` to a separate reader login on the streaming standby. The reader needs schema usage, SELECT on restaurants, menus and food_items, and EXECUTE on browse_lag_us(uuid). Grant no write access. Keep `RESTAURANT_DATABASE_URL` on the writable primary. The service publishes a heartbeat every 500 ms when the reader is configured. Only public profile and menu reads qualify for replica routing. Missing telemetry, paused replay, a different timeline or lag above two seconds sends those reads to the primary. A standby unavailable during startup requires a service restart to re-enable replica routing.

Before a planned switch, stop writes, fence every writer login and drain existing sessions. Record the final flushed WAL position and timeline. Verify the replacement is streaming on that timeline and has replayed through that position. Shut down the old writer and confirm it is fenced before promotion. Verify acknowledged data and writable status on the replacement. Repoint the primary DSN, drain old pools and restart the service. Rebuild the old node as a standby before enabling its reader DSN. If the final position or fencing cannot be verified, keep writes disabled.

### Order Query canary and archive worker

Build the optional HTTP reader with `scripts/build-images.sh order-query-service`.
Provision an independent PostgreSQL primary and physical standby for Query.
Run `order-query-service migrate` using `ORDER_QUERY_MIGRATION_URL`. Give the
runtime role access to the Query tables and execute permission on
`order_query_timeline()`. Give the separate standby role SELECT on
`order_views`, `order_view_history`, and `order_view_diagnostics`, plus execute
permission on `order_query_replayed(uuid,bigint)`. Set the standby role's
`default_transaction_read_only` to `on`.

Enable view publication on all Command writers. Supply
`ORDER_QUERY_SERVICE_TOKEN` to Command and Query from their private configuration.
Capture the Order topic end offsets before exporting and importing the Command
snapshot. Verify shadow parity before routing requests. Start Query with
`ORDER_QUERY_DATABASE_URL`, `ORDER_QUERY_KAFKA_BROKERS`,
`ORDER_QUERY_JWT_PUBLIC_KEY_FILE`, `ORDER_QUERY_START_OFFSETS_FILE`,
`ORDER_QUERY_COMMAND_URL`, and `ORDER_QUERY_STANDBY_DATABASE_URL`.
Query replicas in the same Kafka consumer group must share the same Query
primary and validated backfill. Run `scripts/verify-scale.sh X08` for the
disposable cutover scenario.

Set `GATEWAY_ORDER_QUERY_URL` first on canary Gateway instances. List and history
use Query while its publication, projection, and replica checks pass. The
Gateway falls back to Command when Query is unavailable or cannot serve a
fresh result. Remove `GATEWAY_ORDER_QUERY_URL` and restart Gateway to roll back.

For a quarantined Order record, route reads to Command and inspect the saved
topic, partition, offset and original bytes. Repair any missing projection
versions and verify a fresh Command export at the same boundary. With the
operator migration credentials, run
`order-query-service resolve PARTITION OFFSET "reviewed reason" < snapshot.jsonl`.
Use an audit reason without customer data. This records the database login,
time and disposition for one unresolved coordinate in the same transaction
as snapshot verification. Repeat verification before restoring canary reads.
Other unresolved records, version gaps and lag still block offloading.

To isolate archive consumption, provision its role with
`scripts/bootstrap-order-archive-role.sql`. Run `order-service archive-worker`
with `ORDER_ARCHIVE_DATABASE_URL` and `ORDER_KAFKA_BROKERS`, then switch Command
to `ORDER_ARCHIVE_MODE=external`. Both modes share the archive consumer group
and use the same archive coordinates. Restore embedded mode and stop the
external worker to roll back.
