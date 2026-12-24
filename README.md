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

## Kubernetes development with Tilt

Install Docker, kubectl, kind, Tilt, Python 3 and OpenSSL 3. Start a dedicated
local kind cluster with `kind create cluster --name mealflow --image kindest/node:v1.35.0`.
Select its `kind-mealflow` context and run `tilt up` from the repository root.
Tilt initializes synthetic Kubernetes Secrets in the `mealflow` namespace if
missing, builds all eight images and starts the database-backed services after
their schema migration Jobs succeed. The PostgreSQL, Kafka and Elasticsearch
StatefulSets use persistent volume claims. Runtime containers receive their own
configuration and Secret references. A failed migration leaves its dependent
service in init until the clean expected schema version is present.

The only ingress is Gateway via Traefik, with two ready Gateway replicas. Tilt
forwards TLS on `https://localhost:8443`. The TLS certificate is local and
synthetic. For a trusted local curl request, export only the public certificate:

```bash
kubectl -n mealflow get secret ingress-tls -o 'jsonpath={.data.tls\.crt}' | base64 -d > /tmp/mealflow-ingress.crt
curl --cacert /tmp/mealflow-ingress.crt https://localhost:8443/readyz
```

Kubernetes manifests are rendered with `python3 -B k8s/render.py`; the renderer
uses the current migration versions and checked-in Delivery route fixture.
For a kind cluster with a non-default pod CIDR, set `MEALFLOW_TRUSTED_PROXIES`
to that CIDR before starting Tilt. `./scripts/verify-manifests.sh` creates a
separate disposable kind cluster, validates the manifests and actual Tilt
workflow, verifies TLS ingress and tests a failed migration in an isolated
namespace. It removes only the generated verification cluster on exit.

### Cluster rollout and recovery demo

Run `./scripts/verify-cluster.sh` with the same prerequisites as the manifest
verifier. The script starts a separate disposable kind cluster, deploys the
Tiltfile, seeds all demo accounts, catalog and drivers, and runs both delivery
timelines through trusted TLS Ingress. It captures image IDs, order and
correlation IDs, per-replica rate counters, history, SSE cursors, and archived
Kafka coordinates. A deliberately unread checkout response is verified against
the durable saved result, the serving Gateway is removed, and the same key is
replayed through the surviving replica. The demo also restarts Notification
with committed progress in flight and checks Search outage isolation. The
verification script exits nonzero on any failed assertion and removes its own
cluster; redirect stdout to a private file to retain the JSON evidence.
