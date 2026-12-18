# Contributing to MealFlow

These rules apply to coding agents and human contributors. **Implement one ready specification step per small pull request.** Keep the change reviewable, preserve the business rules and provide evidence that the acceptance criteria passed.

## 1. Start with the specification

| Read | Use it to decide |
|---|---|
| [Implementation spec](03-mealflow-implementation-spec.md), sections 2–3 | Which step is ready, who owns it, its prerequisites, scope, acceptance ID and verification command |
| [High-level design](01-mealflow-high-level-design.md), sections 3 and 6 | Which service owns the decision and which MF requirements apply |
| [Order lifecycle](04-mealflow-order-lifecycle-v2.md) | Which actions are legal, which deadlines apply and how failure is handled |
| [Low-level design](02-mealflow-low-level-design.md), sections 2–7 | HTTP contracts, Kafka payloads, transaction boundaries, locks and constraints |

1. Read applicable repository instructions and inspect the working tree. Preserve existing work. Never discard changes to get a clean checkout.
2. Identify the assigned step and check its **Requires** column against the target branch. Follow the dependency graph. For example, O06 and O07 precede O02 despite their numbering.
3. Before editing, state the step ID, owning service, MF IDs, acceptance ID, intended files and verification plan. Identify any migration, consumer or transaction affected.
4. If documents disagree, cite the conflicting sections and explain the observable impact. Ask for the missing business decision before implementing the disputed behavior. Continue any unaffected work.
5. Keep approved rule or contract changes synchronized with the affected documents and producer and consumer fixtures. Never weaken a test or silently edit the spec to make an implementation pass.

## 2. Branches, commits and pull requests

Start from the current target branch after its prerequisites have merged. Create a dedicated branch for the step. Keep tests, migrations, generated code and documentation required by that step together. Exclude unrelated cleanup, dependency upgrades and later features.

| Item | Convention | Example |
|---|---|---|
| Branch | `<type>/<lowercase-step>-<scope>-<short-action>` | `feat/o06-order-expire-drafts` |
| Commit | `<type>(<scope>): <imperative summary> [<STEP>]` | `feat(order): expire drafts after five minutes [O06]` |
| PR title | `[<STEP>] <type>(<scope>): <imperative summary>` | `[O06] feat(order): expire drafts after five minutes` |

- Use `feat`, `fix`, `test`, `refactor`, `docs`, `chore` or `ci`. Use a stable scope such as `order`, `delivery`, `gateway` or `infra`. For maintenance outside the plan, use the actual issue ID or a descriptive scope. Never invent a spec ID.
- Keep one business outcome per PR. A cross-service step such as P02 may touch both named owners. If a step needs several PRs, use explicit parts such as `[O06 1/2]`, document their dependencies and keep the step open until the full acceptance check passes.
- For O06, include draft creation, editing, expiry and their tests. Leave quote assembly to O07 and checkout to O02.
- If another branch is under review, work on an independent ready step in a separate worktree. Avoid pulling unmerged changes into an unrelated PR.
- Stage specific files and inspect the staged diff. Never force-push a shared branch, bypass checks, merge a PR or publish changes beyond the requested scope.

## 3. Implement with tests first

1. **Specify** the actor, initial state, request or event, expected response, persistent changes and forbidden side effects. Add a contract fixture when the wire format changes.
2. **Red** — write the acceptance or regression test first. Confirm the failure comes from the missing behavior. A broken environment is a separate issue.
3. **Green** — implement the smallest complete change that passes the test.
4. **Refactor** — simplify names, control flow and duplication while keeping the tests green.
5. **Verify** the named check, affected modules and relevant integration cases. Record exact commands and observed results. Distinguish passed, failed, skipped and blocked checks.

For a bug fix, reproduce the defect and keep the regression test. Use table-driven tests for state transitions. Include invalid predecessors, unauthorized actors, duplicate operations and boundary times where relevant.

## 4. Write idiomatic Go

| Location | Responsibility |
|---|---|
| `cmd/<service>` | Load validated configuration, wire dependencies and manage shutdown |
| `internal/api` | Decode requests, obtain trusted identity, validate input and map domain errors to HTTP |
| `internal/application` | Coordinate use cases, dependencies and transaction boundaries |
| `internal/domain` | Express business rules, types, transitions and invariants |
| `internal/repository` | Execute parameterized SQL with pgx and sqlc |
| `internal/messaging` | Encode and decode contracts, publish outbox records and consume Kafka messages |

Create packages only where needed. Each service owns its Go module. Never import another service’s internal packages or reach into its database.

- Run `gofmt`. Use idiomatic names, short functions, early returns and one clear responsibility per function. Name business constants and use typed states. Keep the five-minute lifetime in one authoritative rule.
- Keep handlers thin. Put transition rules in the domain and transaction orchestration in the application layer. Reuse an existing helper before introducing a new abstraction.
- Prefer concrete types until a consumer needs an interface. Define small interfaces at the consuming package. Inject clocks and external dependencies where tests need control. Avoid mutable package globals.
- Pass `ctx context.Context` first for request-scoped operations. Propagate deadlines and cancellation through SQL, HTTP and messaging calls. Call cancel functions and release resources on every path.
- Handle errors explicitly. Wrap causes with `fmt.Errorf("load order: %w", err)` when callers need the cause. Use `errors.Is` and `errors.As` for classification. Avoid string matching, ignored errors and panics for expected failures.
- Give every goroutine an owner, a shutdown signal and a way to wait for completion. Bound concurrency and queues. Use database constraints for invariants shared across replicas.
- Use `slog` with request, correlation, order and event IDs as appropriate. Explain non-obvious decisions such as lock order or retry safety in comments. Never log passwords, tokens, connection strings, free-form notes or full request bodies.
- Use integer minor units with an explicit currency for money. Store instants in UTC and use the restaurant time zone for opening hours. Keep configurable demo settings separate from fixed business rules.

## 5. Preserve business invariants

Check these rules whenever a step touches the relevant flow. The lifecycle and LLD contain the full transition matrix and failure policies.

| Area | Rule that must remain true |
|---|---|
| Identity | Public sign-up creates a customer. Privileged roles require a single-use invitation. Gateway verifies JWT and route access. Each service verifies resource ownership. |
| Draft | The draft expires exactly five minutes after creation. Editing and quoting never extend it. At equality it is expired. Enforce expiry after locking even when the worker is down. Return 410 for an expired draft. |
| Quote and checkout | One restaurant per order. Use authoritative menu prices and simulated route fees. Invalidate edited quotes. Freeze accepted terms once. Only checkout emits `order.payment-requested`. Replay an already committed result before checking the old draft deadline. |
| Payment | Simulate one approval or decline per order. No real money movement or refund workflow. Serialize cancellation against Order’s approval commit. A late outcome cannot reopen a cancelled order. |
| Kitchen | Only `order.restaurant-requested` opens a ticket. Restaurant acceptance starts preparation and dispatch in parallel. Keep addresses and delivery instructions out of kitchen events. |
| Delivery | Use seeded zones and offline pricing. Match in the pickup zone. Reserve one pending offer per driver and delivery. A driver must accept before assignment. Expiry or decline releases only that reservation. |
| Pickup | Order must observe both kitchen READY and DRIVER_ASSIGNED in either order. Emit `order.pickup-authorized` once for the current assignment. Delivery verifies the grant and authenticated driver before pickup. |
| Failure | Respect the independent ticket, offer and dispatch clocks. Before pickup, request kitchen cancellation on delivery failure. After pickup, record a review case. Release the driver on terminal outcomes. |
| Notification | Persist recipient-scoped updates before SSE transmission. Resume with Last-Event-ID and prevent stale order versions from regressing the timeline. A notification outage cannot block fulfilment. |
| Gateway | Preserve fixed reverse-proxy routes, trusted identity headers, rate limits, per-upstream breakers, timeouts and SSE handling. Keep local quotas explicitly per replica. Never blindly retry mutations. |

The demo defaults are two minutes for a pending kitchen ticket, 30 seconds for an offer and five minutes for dispatch. The dispatch clock starts at delivery creation, independently of draft expiry.

## 6. Run PostgreSQL locally with Docker Compose

F01 owns local infrastructure. Reuse existing Compose definitions and pinned image versions. Provision one PostgreSQL instance, database, named volume and separate credentials per stateful service. Gateway has no database. Use distinct environment variable prefixes for `USER`, `ORDER`, `PAYMENT`, `RESTAURANT`, `DELIVERY`, `NOTIFICATION` and `SEARCH`.

### Local credentials

- Store local PostgreSQL usernames and passwords in a private root `.env`. Commit only `.env.example` with empty credential fields. Exclude `.env` and personal overrides in both `.gitignore` and `.dockerignore`. Preserve existing local values.
- Pass only the owning service’s variables to its container. Never load the entire shared file into every container. Keep bootstrap credentials out of application processes. Use a separate, least-privileged runtime role and run migrations with an appropriate migration identity.
- Use CI secrets and Kubernetes Secret references outside local development. Never print resolved Compose configuration, attach a populated environment file or paste secrets into a PR.

Example entries for the Order database in `.env.example`. Fill the blank values only in the local `.env`.

```dotenv
ORDER_DB_NAME=mealflow_order
ORDER_DB_PORT=5433
ORDER_DB_ADMIN_USER=
ORDER_DB_ADMIN_PASSWORD=
ORDER_DB_USER=
ORDER_DB_PASSWORD=
```

Example database service for local development. The image tag and host port are illustrative. Follow the repository pin and reserve a unique host port for each database. Use the volume path appropriate to that image.

```yaml
services:
  order-db:
    image: postgres:17
    environment:
      POSTGRES_DB: ${ORDER_DB_NAME:?Set ORDER_DB_NAME}
      POSTGRES_USER: ${ORDER_DB_ADMIN_USER:?Set ORDER_DB_ADMIN_USER}
      POSTGRES_PASSWORD: ${ORDER_DB_ADMIN_PASSWORD:?Set ORDER_DB_ADMIN_PASSWORD}
    ports:
      - "127.0.0.1:${ORDER_DB_PORT:-5433}:5432"
    volumes:
      - order-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", 'pg_isready -U "$${POSTGRES_USER}" -d "$${POSTGRES_DB}"']
      interval: 5s
      timeout: 3s
      retries: 10

volumes:
  order-data:
```

The example starts the database only. F01 must also provide an idempotent bootstrap command that creates the runtime role using `ORDER_DB_USER` and `ORDER_DB_PASSWORD`. Grant only required access to the service database, schema, tables and sequences. Apply grants to future objects created by the migration role. Verify the application can connect as its runtime role and cannot use another service’s data.

### Local startup checklist

1. Check that `.env` is ignored before writing credentials. Copy the template only if the local file is absent. Fill in the credentials privately before starting Compose.

   ```bash
   git check-ignore -q .env && (
     umask 077
     test -e .env || cp .env.example .env
   )
   ```

2. Validate configuration without printing resolved secrets. Start only the dependencies needed for the selected step. Adapt the service name to the repository.

   ```bash
   docker compose --env-file .env config --quiet
   docker compose --env-file .env up -d --wait order-db
   docker compose ps order-db
   ```

3. Run the repository bootstrap and migrations. Verify an authenticated query through the application role. A healthy PostgreSQL process alone does not prove that the schema or runtime grants are correct.
4. From the host, connect to `127.0.0.1` and the mapped port. From another Compose service, use `order-db:5432`. Map the application’s own runtime variables explicitly. Validate required settings on startup.
5. Stop the local instance with `docker compose stop order-db`. Preserve the volume. Editing bootstrap variables does not rotate credentials in an initialized database. Use a deliberate role update. Never delete persistent volumes to fix an authentication error without explicit authorization.

## 7. Protect transactions, migrations and messaging

- Use versioned migrations owned by the service. Add a new migration for a schema already applied in shared environments. Describe the rollback or forward-recovery plan. Check both an empty database and an existing fixture.
- Use parameterized queries. Keep SQL and generated queries together. Run `sqlc generate` from the relevant configuration directory when inputs change. Review the diff and never hand-edit generated files.
- Keep transactions short. Recheck state and deadlines after acquiring locks. For dispatch, lock delivery, driver availability and offer in that order. Never wait for driver input or call HTTP, Kafka or Elasticsearch inside a database transaction.
- Commit business state, history, idempotency result and outbox records together where applicable. Enforce uniqueness in PostgreSQL. Reuse stable IDs and distinguish a rolled-back transaction from an unknown commit outcome.
- Partition order events by order ID. Preserve event ID on retry, correlation ID across the workflow and causation ID for the direct trigger. Version schema and aggregate state separately. Update producer and consumer fixtures together.
- Atomically persist the consumer receipt with the effect or durable pending work. Advance contiguous offsets only after commit. Bound retries, quarantine invalid inputs and keep the original bytes available for diagnosis. Never assume global order across Kafka topics.
- Run race tests with independent database connections and a synchronization barrier. Use real PostgreSQL, Kafka or Elasticsearch for the adapter behavior under test. Avoid timing-dependent sleeps and direct edits that manufacture the expected result.

## 8. Verify before handoff

Run the exact acceptance command from the assigned spec step or a documented equivalent. Confirm that the intended test actually ran. For example, run this O06 check from the repository root.

```bash
(cd order-service && go test -count=1 -v -run '^TestDraftExpiry$' ./...)
```

From each affected Go module, check formatting, tests and static analysis. Format only files touched by the step. Investigate any existing unrelated formatting issues separately.

```bash
gofmt -l .
go test -count=1 ./...
go vet ./...
```

- Run `go test -race -count=1 ./...` for concurrent Go code. A race detector cannot prove cross-replica database correctness.
- For changes to authorization, demonstrate denial of an unauthorized actor with zero writes. For event changes, run both contract suites and replay duplicate or early events. For recovery changes, restart at the specific failure boundary and verify durable state.
- Run `git diff --check` and `git diff --cached --check`. Review staged, unstaged and untracked files for unrelated changes, generated artifacts and secrets.
- If a check cannot run, report the exact blocker, affected acceptance IDs and remaining verification. Never claim a passing check from a proposed command, an empty test selection or a skipped integration suite.

## 9. PR description and completion

Use this template for a PR or an agent handoff. Replace every placeholder with evidence or a brief explanation of why it does not apply.

```markdown
## Scope
- Step and acceptance ID
- MF requirements and merged prerequisites
- Observable behavior and service owner
- Explicit exclusions

## Design and risk
- Business rule, authorization and failure behavior
- Transaction boundary, locks and idempotency
- HTTP or event changes and affected consumers
- Migration, configuration and recovery plan

## Verification
- Failing reproduction before the change
- Commands run and observed results
- Durable evidence such as row counts, event IDs, offsets or response codes
- Checks skipped or blocked and remaining risks
```

A step is complete when its acceptance criteria have evidence, applicable checks pass, the diff is scoped and the documentation matches the implementation. Report the next eligible step separately. Do not silently include it in the current PR.
