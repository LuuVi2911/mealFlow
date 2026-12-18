# MealFlow implementation specification

**Execution plan · 18 December 2026 · Lifecycle v2**

[High-level requirements](01-mealflow-high-level-design.md) · [Technical contracts](02-mealflow-low-level-design.md) · [Business rules and failure cases](04-mealflow-order-lifecycle-v2.md)

The 41 changes below are planned work. Each has an owner, prerequisites, an observable acceptance check and a proposed verification command. Existing step IDs are retained for traceability. Follow the merge sequence in section 2.

## 1. Spec-driven workflow

1. **Specify.** Pick one step whose prerequisites are merged. Read its MF requirements and the owning LLD service section. Add or update the versioned contract or behavior fixture in the repository before writing the handler. For an internal operation, a state-transition or migration fixture is sufficient. Record inputs, actor, initial state, expected output and durable effects.
2. **Plan.** Name the owning module, migration or query, transaction boundary and external adapter involved. Reuse an existing implementation where available. If a business rule or wire contract must change, amend the spec and consumer fixtures in the same reviewed change.
3. **Prove the gap.** Add the named acceptance check or an equivalent existing check. Demonstrate that it fails for the intended missing behavior. When the repository has no comparable harness, add the smallest harness needed for this step.
4. **Implement and verify.** Complete the implementation tasks, then run the targeted check and affected module gates. For a database race use two independent connections and a synchronization barrier. For restart behavior inject failure at the named boundary. Record database counts, state transitions or offsets that distinguish success from an accidental pass.
5. **Close the step.** Include requirement and step IDs, contracts changed, exact commands, test output and remaining scope in the PR. Mark a step complete only when its proof passes against the stated adapter. A passing happy-path demo alone is insufficient for a concurrency or crash-recovery step.

**Repository assumptions.** The design uses a monorepo with a separate Go module per service. Commands below assume module folders at repository root. Adapt paths to the actual checkout. The named tests and scripts are deliverables to implement. New scripts should accept environment configuration, use synthetic credentials and exit nonzero on any failed assertion.

**Per-change gates.** In each changed module run `go test ./...` and `go vet ./...`. Run `go test -race ./...` for concurrent Go code and use real PostgreSQL, Kafka or Elasticsearch for their adapter behavior. Check gofmt. For SQL changes, apply migrations to an empty database and an existing fixture, regenerate with sqlc where affected and inspect the resulting diff. If a step changes an event, run its producer and consumer fixture tests. Check that the selected test actually ran. Go can report success when a name matches no tests.

## 2. Merge sequence

Implement fixtures before adapters. Each dependency must precede its consumer. D00 supplies the offline route contract before checkout. O06 and O07 introduce drafts and quotes before O02. D04 handles driver consent before D03 permits pickup. D03 can test a fixture grant before O05 produces the live event.

| Step | Owner | Deliverable | Requires |
|---|---|---|---|
| F01 | foundation | Repository and local harness | — |
| F02 | contracts | Envelope contract and example fixtures | F01 |
| U01 | user-service | User database and single-use registration | F01, F02 |
| U02 | user-service | Registration HTTP contract | U01 |
| U03 | user-service | Login and JWT verification contract | U02 |
| G01 | api-gateway | Gateway public and protected routing | U03 |
| G02 | api-gateway | Reverse proxy, budgets and safe forwarding | G01 |
| G03 | api-gateway | Rate limits, circuit isolation and SSE transport | G02 |
| B01 | user-service | Transactional outbox publisher | U01, F02 |
| R01 | restaurant-service | Restaurant ownership, seeded catalog and public reads | U01, G01 |
| R02 | restaurant-service | Owner menu and description commands | R01, B01 |
| R03 | restaurant-service | Authoritative checkout quote | R01 |
| D00 | delivery-service | Offline location fixtures and route quote | F01, F02 |
| O01 | order-service | Order persistence and transition rules | F01, F02 |
| O06 | order-service | Editable drafts and absolute expiration | O01, G02, B01 |
| O07 | order-service | Assemble and invalidate customer quotes | O06, R03, D00 |
| O02 | order-service | Checkout, replay and expiry races | O07, B01 |
| O03 | order-service | Inbox, pending inputs and replay worker | O01, F02 |
| O04 | order-service | Cancellation cutoff and approval handling | O02, O03 |
| P01 | payment-service | Deterministic approval simulator | O02, O03, B01 |
| P02 | payment-service + order-service | Missing decisions and late outcome recovery | P01, O04 |
| R04 | restaurant-service | Kitchen ticket intake | R02, O04, O03 |
| R05 | restaurant-service | Owner decisions, preparation and ticket expiry | R04 |
| D01 | delivery-service | Driver availability and durable delivery intake | D00, R05, U01, O03, B01 |
| D02 | delivery-service | Concurrent matching and offer reservation | D01 |
| D04 | delivery-service | Driver consent, expiry and search deadline | D02, G02 |
| D03 | delivery-service | Assignment-scoped pickup and fulfilment | D04, G01 |
| O05 | order-service | Parallel kitchen and driver workflow | O03, O04, R05, D03 |
| A01 | order-service | Full-fidelity archive storage | F02, O01 |
| A02 | order-service | Archive consumer and timeline inspection | A01, B01 |
| N01 | notification-service | Recipient-scoped notification creation | O05, F02, O03, B01 |
| N02 | notification-service | Recoverable simulated delivery worker | N01 |
| N03 | notification-service | Recipient SSE and replay across replicas | N01, G03 |
| S01 | search-service | Recoverable catalog projection | R02, F02, O03 |
| S02 | search-service | Versioned indexing and catalog search | S01, G01 |
| S03 | search-service | Popularity and index rebuild | S02, O05 |
| E01 | system | Two successful delivery timelines | O05, P02, D03, N02, N03, S03, A02, G03 |
| E02 | system | Failure injection and recovery evidence | E01 |
| K01 | deployment | Package service images | E01 |
| K02 | deployment | Configure the thesis cluster | K01 |
| K03 | deployment | Verify rollout and recovery | K02, E02 |

## 3. Implementation steps

The owner runs the proposed check in addition to the per-change gates. A named Go test must report an executed test case. For multi-service steps, scripts start the required dependencies and assert the resulting state rather than relying on an HTTP success code alone.

### F01 · Repository and local harness

| Owner | Requires | Requirements |
|---|---|---|
| foundation | — | MF-12 |

**Implementation**\
Establish the module directories and the documented service layout. Pin Go/tool versions, add repeatable formatting and module-test commands, and create Compose profiles for PostgreSQL, Kafka, Kafka UI and Elasticsearch. Document how to start only the dependencies a test uses.

**Guardrails**\
Do not share a database account across services or import another service’s internal packages.

**Outside this step**\
Business endpoints, deployments and cloud infrastructure.

**Acceptance F01-AC1**\
From a fresh checkout run docker compose config and start the database and broker profiles. Assert separate DB identities and run a module smoke test from its own go.mod.

```bash
docker compose config && ./scripts/verify-local-bootstrap.sh
```

### F02 · Envelope contract and example fixtures

| Owner | Requires | Requirements |
|---|---|---|
| contracts | F01 | MF-10, MF-11 |

**Implementation**\
Define the six topics and the LLD section 3 envelope, keys, versions, recipient fields and causation rules. Supply request, approval, ticket, offer, assignment, pickup grant, progress, completion and catalog fixtures plus invalid bytes. Include the same event twice and a valid pair in reversed order.

**Guardrails**\
Do not put passwords, JWTs or invite secrets into fixtures. Do not equate topic order with global order.

**Outside this step**\
Broker clients, publishing and tracing platform.

**Acceptance F02-AC1**\
Validate each producer fixture against intended consumer schemas. Reject missing IDs and unsupported schemas. Check that kitchen fixtures omit destination data and offers include only the destination zone. Retain the malformed bytes for the archive test.

```bash
./scripts/verify-event-fixtures.sh
```

### U01 · User database and single-use registration

| Owner | Requires | Requirements |
|---|---|---|
| user-service | F01, F02 | MF-02, MF-10 |

**Implementation**\
Add users, invitations and user outbox migrations. Define normalized email uniqueness, a hashed invitation token, expiry and reserved ID/role. Implement registration in one transaction. Create the password hash before taking a lock. Seed synthetic owner and driver invitation mappings.

**Guardrails**\
Do not let a request assign its own role. Do not commit the invite claim if the user insert fails.

**Outside this step**\
Login, gateway routing and email verification.

**Acceptance U01-AC1**\
With real PostgreSQL, synchronize two registrations for one invitation. Assert one account and one registration outbox row. Force duplicate-email failure and verify the invitation is still reusable.

```bash
(cd user-service && go test -count=1 -v -run '^TestRegistrationAtomicity$' ./...)
```

### U02 · Registration HTTP contract

| Owner | Requires | Requirements |
|---|---|---|
| user-service | U01 | MF-01, MF-02 |

**Implementation**\
Specify POST /auth/register with customer and invited examples, response shape and invalid-input outcomes. Implement decoding, validation and domain-error mapping. Check the registration event fixture contains only approved identity fields.

**Guardrails**\
Do not echo password hashes or invitation tokens in responses, events or logs.

**Outside this step**\
JWT issuance and registration UI.

**Acceptance U02-AC1**\
POST one customer and one valid invited driver. Assert roles from persisted data, conflict on duplicate email and failure for expired or reused invite. Inspect captured response and event fields.

```bash
(cd user-service && go test -count=1 -v -run '^TestRegisterHTTP$' ./...)
```

### U03 · Login and JWT verification contract

| Owner | Requires | Requirements |
|---|---|---|
| user-service | U02 | MF-01 |

**Implementation**\
Document issuer, audience, allowed signing algorithm, role, subject, expiry and test-key configuration. Implement credential lookup and verification followed by signing outside a DB transaction. Supply valid, expired and wrong-audience fixtures for downstream tests.

**Guardrails**\
Do not distribute the private signing key to the gateway. Do not distinguish unknown email from wrong password in the public failure.

**Outside this step**\
Refresh tokens, social login and account recovery.

**Acceptance U03-AC1**\
Register then log in. Verify public-key validation and claims, equal public failures for bad credentials, and deterministic expiry using an injected clock.

```bash
(cd user-service && go test -count=1 -v -run '^TestLoginJWT$' ./...)
```

### G01 · Gateway public and protected routing

| Owner | Requires | Requirements |
|---|---|---|
| api-gateway | U03 | MF-01 |

**Implementation**\
Declare a method-and-route policy for public operations and each role. Proxy registration/login to User. Validate signature, issuer, audience, expiry and role for protected routes. Propagate the verified token and request ID. Use a test downstream for unfinished routes.

**Guardrails**\
Do not trust client-supplied identity headers. Do not expose archive or internal quote routes.

**Outside this step**\
Resource ownership decisions in Gateway and a session database.

**Acceptance G01-AC1**\
With httptest downstreams, an unauthenticated protected call returns 401, wrong role returns 403 before proxy, a valid owner reaches its route, and forged identity headers are removed.

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayPolicy$' ./...)
```

### G02 · Reverse proxy, budgets and safe forwarding

| Owner | Requires | Requirements |
|---|---|---|
| api-gateway | G01 | MF-01, MF-03, MF-17 |

**Implementation**\
Implement a fixed method and path mapping with httputil.ReverseProxy and Rewrite. Enforce body and header limits, redact logs and propagate context, keys and correlation IDs. Apply a three-second ordinary request budget. Limit any GET retry to one within the budget. Add an independent streaming transport path.

**Guardrails**\
Do not silently reissue a POST after forwarding it. Do not log request bodies or bearer tokens.

**Outside this step**\
Quota and circuit tests are in G03. Durable stream replay is in N03.

**Acceptance G02-AC1**\
Stall checkout after receipt. Verify one upstream call, unchanged key, context cancellation and HTTP 504. Reset the upstream before headers to get 502. Reject a forged target. Confirm no secrets in captured logs.

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayTimeout$' ./...)
```

### G03 · Rate limits, circuit isolation and SSE transport

| Owner | Requires | Requirements |
|---|---|---|
| api-gateway | G02 | MF-08, MF-17 |

**Implementation**\
Implement bounded per-replica token buckets, separate stream and upstream concurrency caps, 429 with Retry-After and a per-upstream breaker. Use the LLD 5.1 settings. Drain on shutdown, flush streams and enforce token expiry.

**Guardrails**\
Do not count client errors toward breaker failures or share one breaker across services.

**Outside this step**\
Cluster failover is tested in K03.

**Acceptance G03-AC1**\
GW-01 and GW-03. Freeze time, exhaust the checkout burst and verify another user is unaffected. Induce five upstream failures, verify 503 while open, advance ten seconds and admit one probe. Another route remains healthy. Keep SSE open beyond the ordinary HTTP timeout.

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayTrafficControls$' ./...)
```

### B01 · Transactional outbox publisher

| Owner | Requires | Requirements |
|---|---|---|
| user-service | U01, F02 | MF-10 |

**Implementation**\
Use registration as the first producer. Publish immutable outbox bytes with stable event IDs. Use one active publisher per service via a session advisory lock on a dedicated connection. Keep per-aggregate version/ordinal order, mark a row published only after broker acknowledgment, and stop on lost leadership. Document adapter tests to reuse in later producers.

**Guardrails**\
Do not hold the business transaction open across the Kafka send or claim global exactly-once delivery.

**Outside this step**\
Other domain producers and a general-purpose framework.

**Acceptance B01-AC1**\
Against Kafka and PostgreSQL, crash after broker acknowledgment before marking published. Restart and observe the same ID on replay. Start two workers and verify only the leader publishes normally.

```bash
(cd user-service && go test -count=1 -v -run '^TestOutboxRecovery$' ./...)
```

### R01 · Restaurant ownership, seeded catalog and public reads

| Owner | Requires | Requirements |
|---|---|---|
| restaurant-service | U01, G01 | MF-01, MF-06 |

**Implementation**\
Create restaurant, opening-hour, menu and food tables. Seed an owner_user_id matching the reserved invitation ID, zone, hours and available/unavailable items. Expose read-only profile and active menu with stable ordering and pagination. Include GET /owner/restaurants, pickup ID REST_01 and a second owner for denial checks.

**Guardrails**\
Do not query User DB for ownership or expose archived food in public listings.

**Outside this step**\
Writes, promotions and search indexing.

**Acceptance R01-AC1**\
Register the invited owner. Query the public menu and verify only active items for that restaurant are returned. Include two restaurants in the fixture.

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestPublicCatalog$' ./...)
```

### R02 · Owner menu and description commands

| Owner | Requires | Requirements |
|---|---|---|
| restaurant-service | R01, B01 | MF-06, MF-10 |

**Implementation**\
Define owner CRUD and version-conflict fixtures. Scope description and food writes to the authenticated owner. Create with stable food UUID, update/archive by expected version, and enqueue catalog facts in the same commit. Publish the resulting source version and archive flag.

**Guardrails**\
Do not overwrite a newer menu version or hard-delete an item referenced by an earlier order.

**Outside this step**\
Stock reservation, promotions and owner UI.

**Acceptance R02-AC1**\
Race two updates of version 1. Assert one version 2 and one event. Try a second owner’s token, repeat a matching create, and verify archive hides the item from the public menu.

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestOwnerCatalogRace$' ./...)
```

### R03 · Authoritative checkout quote

| Owner | Requires | Requirements |
|---|---|---|
| restaurant-service | R01 | MF-03, MF-06 |

**Implementation**\
Specify internal quote request/response and synthetic fixtures for lines, currency and availability. In one consistent read validate restaurant hours and all quantities/items. Return integer unit prices, currency, IDs and snapshot fields. Define time-zone handling for opening hours. Return pickupId, menu version, options and normalized snapshot terms for comparison at checkout.

**Guardrails**\
Do not trust client prices, take write locks, reserve stock or expose this internal route via Gateway.

**Outside this step**\
Order persistence and payments.

**Acceptance R03-AC1**\
Quote two active foods, then repeat at a closed time, with an archived item and with a foreign restaurant’s food ID. Each invalid quote fails as a whole. Assert no side effects.

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestQuoteConsistency$' ./...)
```

### D00 · Offline location fixtures and route quote

| Owner | Requires | Requirements |
|---|---|---|
| delivery-service | F01, F02 | MF-03, MF-14 |

**Implementation**\
Create a versioned directed zone table and internal POST /internal/delivery/quote. Resolve pickup and destination from synthetic IDs. Return fee in minor units, currency, estimated minutes and route version. Fail readiness on invalid configuration.

**Guardrails**\
Do not call GPS, maps or external routing services. Do not silently substitute a free route.

**Outside this step**\
Live driver tracking and dynamic pricing.

**Acceptance D00-AC1**\
LOC-01. With external network disabled, REST_01 to HOME_01 and HOME_02 costs 250 and 450 cents with estimates of 8 and 15 minutes. HOME_03 and an unknown ID return distinct 422 codes. Invalid configuration prevents readiness.

```bash
(cd delivery-service && go test -count=1 -v -run '^TestOfflineRouteQuote$' ./...)
```

### O01 · Order persistence and transition rules

| Owner | Requires | Requirements |
|---|---|---|
| order-service | F01, F02 | MF-03, MF-04, MF-13, MF-16 |

**Implementation**\
Create editable lines, order header, immutable snapshot, quote, versioned history, grant, command result, inbox and outbox migrations. Model overall, kitchen and delivery states separately. Encode the LLD section 6 transition matrix as table-driven cases.

**Guardrails**\
Do not allow kitchen readiness alone to advance the order to READY_FOR_PICKUP. Do not reuse the delivery status as the order status.

**Outside this step**\
Remote quote calls and workflow adapters.

**Acceptance O01-AC1**\
Apply migrations and constraints. Run every legal predecessor and invalid transition. Both orders of readiness and assignment permit one grant. Expired and cancelled orders stay terminal.

```bash
(cd order-service && go test -count=1 -v -run '^TestOrderTransitions$' ./...)
```

### O06 · Editable drafts and absolute expiration

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O01, G02, B01 | MF-01, MF-10, MF-13 |

**Implementation**\
Create POST /orders and PATCH /orders/{id}, customer reads and history. Set expiry from a single database timestamp plus five minutes. Check expiry after locking, invalidate quotes on edits and run a batched due worker. Commit EXPIRED with one history change and order.draft-expired.

**Guardrails**\
Do not extend expiry on edit, send a payment request from draft creation or depend on the worker for validation.

**Outside this step**\
Checkout races are verified in O02.

**Acceptance O06-AC1**\
TTL-01 draft checks. Create, edit at +299 s and verify unchanged expiry. Disable the worker. Mutations at +300 and +301 s return 410 DRAFT_EXPIRED. Restart the worker and assert one expiry fact and zero payment requests. Deny a different customer.

```bash
(cd order-service && go test -count=1 -v -run '^TestDraftExpiry$' ./...)
```

### O07 · Assemble and invalidate customer quotes

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O06, R03, D00 | MF-03, MF-13, MF-14 |

**Implementation**\
Implement POST /orders/{id}/quote. Quote one restaurant, price its route and store the accepted terms fingerprint, draft version, expiry and current quote ID. Recheck ownership, deadline and version under lock after the calls.

**Guardrails**\
Do not reserve stock, perform network I/O while locked or take prices from the request.

**Outside this step**\
Payment and dispatch.

**Acceptance O07-AC1**\
LOC-02 pricing setup. Two 1200-cent items plus 450 cents produce 2850. Edit the destination during a delayed quote. The stale write fails. A failed dependency leaves the draft deadline unchanged. A quote never outlives its draft.

```bash
(cd order-service && go test -count=1 -v -run '^TestDraftQuote$' ./...)
```

### O02 · Checkout, replay and expiry races

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O07, B01 | MF-03, MF-10, MF-13, MF-14 |

**Implementation**\
Implement POST /orders/{id}/checkout with quoteId, expectedVersion and Idempotency-Key. Resolve saved outcomes first. Revalidate terms outside locks. Serialize with expiry, check replay again, then commit snapshot, PAYMENT_PENDING, history, saved response and order.payment-requested atomically.

**Guardrails**\
Never reset the draft clock, start payment on a stale quote or discard a committed result just because the draft deadline passed.

**Outside this step**\
Simulator implementation.

**Acceptance O02-AC1**\
TTL-01, TTL-02 and LOC-02. Test +299, +300 and +301 seconds with independent drafts. Hold a lock across expiry. Race equal and different keys. Require one winning payment request, replay after expiry, 409 for conflicting input, 410 for late draft and fresh confirmation on changed price. Later catalog changes cannot alter the snapshot.

```bash
(cd order-service && go test -count=1 -v -run '^TestCheckoutIdempotency$' ./...)
```

### O03 · Inbox, pending inputs and replay worker

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O01, F02 | MF-04, MF-10 |

**Implementation**\
Implement unique receipt per consumer/event, atomic effect-or-defer and contiguous offset acknowledgment. Store original input, dependency and attempts for early valid facts. Resolve a pending row together with its eventual transition. Send exhausted/invalid workflow inputs to diagnostics with IDs and a reason.

**Guardrails**\
Do not lose an early event by marking it processed without persisting its payload. Do not skip a failed offset in the same partition.

**Outside this step**\
Archive ingestion and service-specific side effects.

**Acceptance O03-AC1**\
Deliver an input before its predecessor, redeliver it, then supply the prerequisite. Assert one pending row then one effect and no remaining pending row. Roll back the handler and verify retry is possible.

```bash
(cd order-service && go test -count=1 -v -run '^TestDeferredEvent$' ./...)
```

### O04 · Cancellation cutoff and approval handling

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O02, O03 | MF-04, MF-10 |

**Implementation**\
Serialize cancel, expiry, payment.authorized and payment.failed against one Order row. Check attempt ID, amount and currency. Allow cancellation of a live draft or PAYMENT_PENDING. On eligible approval commit RESTAURANT_PENDING and order.restaurant-requested with item and kitchen fields only.

**Guardrails**\
Do not propagate destination details or allow late approval to revive a cancelled order.

**Outside this step**\
Payment simulator and live kitchen workflow.

**Acceptance O04-AC1**\
Race cancellation and approval with barriers in both orders. Assert CANCELLED and zero handoffs, or one handoff with cancellation returning 409. A decline yields PAYMENT_FAILED. A mismatched amount is quarantined.

```bash
(cd order-service && go test -count=1 -v -run '^TestCancelAuthorizationRace$' ./...)
```

### P01 · Deterministic approval simulator

| Owner | Requires | Requirements |
|---|---|---|
| payment-service | O02, O03, B01 | MF-05, MF-10 |

**Implementation**\
Consume order.payment-requested. Use one decision per order and attempt. Atomically claim receipt, persist deterministic approval or decline and write payment.authorized or payment.failed with matching amount, currency and attempt ID.

**Guardrails**\
Do not move money or invoke a real provider. Ignore unrelated draft and kitchen events.

**Outside this step**\
Timeout reconciliation in P02.

**Acceptance P01-AC1**\
Replay the same envelope and send a new event ID for the same attempt. Each fixture yields one decision and one logical result. Inconsistent terms are quarantined. No decision exists for an unsubmitted draft.

```bash
(cd payment-service && go test -count=1 -v -run '^TestPaymentDecision$' ./...)
```

### P02 · Missing decisions and late outcome recovery

| Owner | Requires | Requirements |
|---|---|---|
| payment-service + order-service | P01, O04 | MF-04, MF-05 |

**Implementation**\
Expose an internal payment lookup and implement an Order reconciliation worker. Reapply the stored outcome through the inbox path. Reissue an unseen request with the original identity. Back off and flag unresolved attempts. Stop on a terminal order.

**Guardrails**\
Do not manufacture a decline from a timeout, generate a fresh payment identity or reopen a terminal order.

**Outside this step**\
Only simulated decisions are in scope.

**Acceptance P02-AC1**\
Delay an outcome across cancellation. Verify no ticket after late approval. Pause publication after decision commit, reconcile, then replay the original event. Assert at most one handoff. An unreachable simulator leaves PAYMENT_PENDING and a diagnostic after bounded retries.

```bash
./scripts/verify-payment-reconciliation.sh
```

### R04 · Kitchen ticket intake

| Owner | Requires | Requirements |
|---|---|---|
| restaurant-service | R02, O04, O03 | MF-04, MF-06 |

**Implementation**\
Consume only order.restaurant-requested. Insert one ticket, notes and lines, response deadline, inbox receipt and restaurant.ticket-created for the authenticated owner identity resolved from restaurant ownership.

**Guardrails**\
Do not take a kitchen order through a public customer route or copy shipping instructions into a ticket.

**Outside this step**\
Kitchen transitions and deadlines in R05.

**Acceptance R04-AC1**\
Replay the request with duplicate and distinct event IDs. Assert one ticket, one owner notification source and the expected menu snapshot despite later product edits.

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestKitchenIntake$' ./...)
```

### R05 · Owner decisions, preparation and ticket expiry

| Owner | Requires | Requirements |
|---|---|---|
| restaurant-service | R04 | MF-06, MF-10 |

**Implementation**\
Add owner queue, accept, reject, start-preparation and ready. Serialize pending decisions with the two-minute timeout worker. Handle order.kitchen-cancellation-requested idempotently and retain the prior state to record any prepared loss.

**Guardrails**\
Do not dispatch directly from restaurant.food-ready or include drop-off information. Never permit a different owner to act.

**Outside this step**\
Delivery assignment and payment simulation.

**Acceptance R05-AC1**\
Race acceptance, rejection and timeout. Exactly one pending decision commits. Reject early ready, deny another owner and verify ACCEPTED → PREPARING → READY. Repeat a kitchen cancellation and observe one acknowledgment.

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestKitchenTransitionRace$' ./...)
```

### D01 · Driver availability and durable delivery intake

| Owner | Requires | Requirements |
|---|---|---|
| delivery-service | D00, R05, U01, O03, B01 | MF-07, MF-14, MF-15 |

**Implementation**\
Seed driver identities and zones, implement guarded availability and consume order.delivery-requested into one WAITING_FOR_DRIVER delivery. Persist an absolute five-minute dispatch deadline. Authenticate internal reads of frozen delivery details.

**Guardrails**\
Never start dispatch on food readiness. Limit pending offers to IDs, zones and expiry.

**Outside this step**\
Matching and acceptance follow in D02 and D04.

**Acceptance D01-AC1**\
Replay intake using different event IDs. Assert one waiting delivery with unchanged deadline. A food-ready event alone creates no delivery. Only the authenticated driver may change their availability.

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDeliveryIntake$' ./...)
```

### D02 · Concurrent matching and offer reservation

| Owner | Requires | Requirements |
|---|---|---|
| delivery-service | D01 | MF-07, MF-10, MF-14, MF-15 |

**Implementation**\
Lock one due delivery, select an eligible driver with SKIP LOCKED in pickup zone and deterministic order. Create a PENDING offer capped at 30 seconds or the remaining search time. Mark the driver OFFERED and commit the notification event. Use partial uniqueness and round-based exclusions.

**Guardrails**\
Do not assign on reservation or keep a transaction open awaiting HTTP input.

**Outside this step**\
Driver decisions and expiry in D04.

**Acceptance D02-AC1**\
LOC-02. Start two workers on two orders with one eligible A driver and an idle B driver. Verify one pending offer to A, no automatic assignment and the other order waiting. A locked candidate never creates an immediate failure.

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDispatchContention$' ./...)
```

### D04 · Driver consent, expiry and search deadline

| Owner | Requires | Requirements |
|---|---|---|
| delivery-service | D02, G02 | MF-07, MF-10, MF-15 |

**Implementation**\
Expose offer list, accept and decline. Lock delivery, driver and offer consistently. Recheck actor, reservation, deadlines and state. Accept atomically updates offer, assignment, BUSY driver, delivery and outbox. Release the matching reservation on decline, offline or expiry. Recover due rows after restart.

**Guardrails**\
Never accept at or past a deadline, release a newer reservation or reset dispatch time on retry.

**Outside this step**\
Fulfilment commands in D03.

**Acceptance D04-AC1**\
Race accept with expiry and offline. Assert one result, no stale reservation and a 409 for a late accept. Decline A and offer to B. Restart after expiry and verify recovery. At search timeout verify one NO_DRIVER result and no pending offers.

```bash
(cd delivery-service && go test -count=1 -v -run '^TestOfferConsentAndExpiry$' ./...)
```

### D03 · Assignment-scoped pickup and fulfilment

| Owner | Requires | Requirements |
|---|---|---|
| delivery-service | D04, G01 | MF-01, MF-07, MF-16 |

**Implementation**\
Consume order.pickup-authorized for the current assignment. Implement pickup, start, complete and fail. Validate the authenticated driver and legal predecessor under lock. Revoke grant and release driver on terminal outcomes. Record stage, reason and a review entry for a post-pickup failure. Add diagnostic alerts for stalled work.

**Guardrails**\
Do not allow pickup from assignment alone, automatically replace an assigned driver or grant access to another driver.

**Outside this step**\
Physical GPS and automatic arrival tracking.

**Acceptance D03-AC1**\
Reject early pickup with 409 and deny the wrong driver. Apply a matching grant twice. Complete a delivery and assert driver available once. Run separate failures before and after pickup and verify review only for the latter.

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDriverFulfilment$' ./...)
```

### O05 · Parallel kitchen and driver workflow

| Owner | Requires | Requirements |
|---|---|---|
| order-service | O03, O04, R05, D03 | MF-04, MF-07, MF-10, MF-15, MF-16 |

**Implementation**\
Map every LLD section 6 transition. On restaurant acceptance issue order.delivery-requested once. Combine readiness and active assignment under one order lock. Emit order.pickup-authorized once per assignment and one order.progress-updated per customer-visible change. Handle pre-pickup kitchen cancellation and post-pickup review. Emit order.delivered for Search.

**Guardrails**\
Do not rely on topic arrival order, block dispatch on food readiness or allow a stale event to regress the order.

**Outside this step**\
User-facing streams in N03.

**Acceptance O05-AC1**\
Run readiness first, assignment first and simultaneous inputs. Require two independent progress changes and one grant. Replay pickup before a missing prerequisite. Verify terminal failure absorbs late facts, only pre-pickup failure requests kitchen cancellation and a replayed completion does not duplicate popularity.

```bash
(cd order-service && go test -count=1 -v -run '^TestOrderLifecycleReplay$' ./...)
```

### A01 · Full-fidelity archive storage

| Owner | Requires | Requirements |
|---|---|---|
| order-service | F02, O01 | MF-11 |

**Implementation**\
Persist append-only raw observations with original bytes, headers, topic, partition, offset, UTC occurrence and recording times, extracted IDs and diagnostic flags. Enforce unique coordinates and a separate index of logical events with unique valid IDs. Index internal timeline queries.

**Guardrails**\
Do not discard unknown fields during re-encoding or expose raw archive through customer history.

**Outside this step**\
Broker consumption and event-sourced aggregate reconstruction.

**Acceptance A01-AC1**\
Round-trip a nested unknown field and malformed binary bytes. Reconsume the same coordinate, then publish the same ID at a new offset. Assert one row per distinct coordinate and one logical record for the valid event.

```bash
(cd order-service && go test -count=1 -v -run '^TestArchiveBytes$' ./...)
```

### A02 · Archive consumer and timeline inspection

| Owner | Requires | Requirements |
|---|---|---|
| order-service | A01, B01 | MF-11 |

**Implementation**\
Run an independent group across all six domain topics, starting at earliest retained on first install. Commit only contiguous offsets after durable writes. Document an internal query by order ID with occurrence time and coordinate tie-breakers. Join diagnosis through causation, request and correlation IDs.

**Guardrails**\
Do not make business handlers wait for archive writes or skip past an uncommitted record.

**Outside this step**\
Analytics dashboards, OpenTelemetry platform and replay as source of truth.

**Acceptance A02-AC1**\
Pause the archive database writer, publish valid/malformed/valid, and resume. Verify all bytes, one logical copy after restart, unchanged workflow progress and offsets advancing only after commit.

```bash
(cd order-service && go test -count=1 -v -run '^TestArchiveRecovery$' ./...)
```

### N01 · Recipient-scoped notification creation

| Owner | Requires | Requirements |
|---|---|---|
| notification-service | O05, F02, O03, B01 | MF-08, MF-10 |

**Implementation**\
Consume order.progress-updated, restaurant.ticket-created and delivery.offer-created only. Persist a scoped notification per source, recipient and channel. Assign a monotonic cursor under a recipient row lock. Create sender jobs and notification.created atomically. Implement own list and first-write-only read timestamp.

**Guardrails**\
Do not consume notification outcomes as triggers for new notifications or let one user read another’s messages.

**Outside this step**\
Simulated sender and real delivery channels.

**Acceptance N01-AC1**\
Replay a lifecycle event twice for each channel and feed the result event back. Assert one message per expected key, zero feedback messages, and unchanged timestamp on repeated mark-read.

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationInbox$' ./...)
```

### N02 · Recoverable simulated delivery worker

| Owner | Requires | Requirements |
|---|---|---|
| notification-service | N01 | MF-08 |

**Implementation**\
Claim pending jobs with a lease, call the simulated sender outside the transaction and store a receipt keyed by stable delivery ID. Only the current lease holder may finalize. Record success or exhausted failure and its outbox event. Keep retries bounded and configurable.

**Guardrails**\
Do not claim exactly-once sending from Kafka offsets alone or repeat a completed simulated send.

**Outside this step**\
Real email/SMS, templates beyond demo content and marketing workflows.

**Acceptance N02-AC1**\
Crash between durable simulated receipt and finalization. Expire the lease and retry. Assert one send receipt and one committed success event. Test an exhausted permanent failure independently.

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationLeaseRecovery$' ./...)
```

### N03 · Recipient SSE and replay across replicas

| Owner | Requires | Requirements |
|---|---|---|
| notification-service | N01, G03 | MF-01, MF-08, MF-17 |

**Implementation**\
Implement authenticated GET /notifications/stream over the durable inbox. Validate Last-Event-ID. Capture a high-water cursor for a fresh snapshot after retention gaps. Flush bounded batches, heartbeat every 15 seconds and disconnect slow or expired sessions.

**Guardrails**\
Do not rely only on process-local notifications. Never allow one recipient to replay another inbox.

**Outside this step**\
External messaging and frontend UI.

**Acceptance N03-AC1**\
SSE-01. Disconnect during assignment, persist an update from another instance and resume with the previous cursor. Deduplicate replayed cursor and order version. Verify final status, no leaked data, safe resync after retention and closure at token expiry.

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationStreamReplay$' ./...)
```

### S01 · Recoverable catalog projection

| Owner | Requires | Requirements |
|---|---|---|
| search-service | R02, F02, O03 | MF-09, MF-10 |

**Implementation**\
Migrate restaurant and food projections, inbox, jobs, failures and rebuild runs. On catalog changes claim receipt, compare source version, apply newer snapshot and enqueue affected foods in one transaction. Increase a food’s document version even when the change originated on its restaurant.

**Guardrails**\
Do not use schema eventVersion as the entity version or update Elasticsearch in the SQL transaction.

**Outside this step**\
Query APIs and popularity ranking.

**Acceptance S01-AC1**\
Apply versions 3, 5 (archived), 4, then replay 5. Verify the projection stays archived and no job can resurrect version 4. Change restaurant data and verify affected food document versions increase.

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchProjectionVersions$' ./...)
```

### S02 · Versioned indexing and catalog search

| Owner | Requires | Requirements |
|---|---|---|
| search-service | S01, G01 | MF-09 |

**Implementation**\
Define mappings, index alias and versioned tombstone behavior. Claim jobs with a lease, write to Elasticsearch outside PostgreSQL, then finalize using the lease token. Provide exact-name, full-text, fuzzy and filtered search with stable pagination and public archive exclusion.

**Guardrails**\
Do not use Search to authorize checkout prices or return tombstones. Do not lose jobs when Elasticsearch fails.

**Outside this step**\
Autocomplete, grouping, semantic embeddings and hybrid ranking.

**Acceptance S02-AC1**\
Use real Elasticsearch. Deliver old jobs after the tombstone, stop/restart indexing and verify the item stays hidden. Query exact, fuzzy and filtered fixtures and assert expected IDs and stable order.

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchIndexRecovery$' ./...)
```

### S03 · Popularity and index rebuild

| Owner | Requires | Requirements |
|---|---|---|
| search-service | S02, O05 | MF-09 |

**Implementation**\
Apply order.delivered once per source event to item popularity in a local transaction. Use a fresh index for backfill, track a projection watermark and catch up changes during the rebuild. Validate document counts, tombstones and sample query agreement before switching the read alias.

**Guardrails**\
Do not delete the live index before validation or double-count a replayed delivery.

**Outside this step**\
Personalization, semantic ranking and an analytics service.

**Acceptance S03-AC1**\
Replay a delivered event then rebuild while changing one active item and archiving another. Verify unchanged popularity on replay, current results after alias swap and continued use of old alias on failed validation.

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchRebuild$' ./...)
```

### E01 · Two successful delivery timelines

| Owner | Requires | Requirements |
|---|---|---|
| system | O05, P02, D03, N02, N03, S03, A02, G03 | MF-01, MF-03, MF-06, MF-07, MF-08, MF-09, MF-11, MF-14, MF-15, MF-16 |

**Implementation**\
Seed one customer, one owner and two invited drivers in the pickup zone. Use the public gateway to create, edit, quote and retry checkout. Accept the ticket, have driver A decline and B accept. Run food-first and assignment-first cases. Complete through driver commands. Capture streamed progress, archive and search evidence using bounded polling.

**Guardrails**\
Do not bypass state machines with direct DB edits or use arbitrary sleeps to make assertions pass.

**Outside this step**\
Kubernetes rollout and exceptional workflows.

**Acceptance E01-AC1**\
Each run yields one order ID, approval, ticket, delivery, accepted assignment, pickup grant and completion. Driver B becomes AVAILABLE. Both readiness and assignment appear in the timeline and customer sees DELIVERED. Search increments popularity once.

```bash
./scripts/demo-success.sh
```

### E02 · Failure injection and recovery evidence

| Owner | Requires | Requirements |
|---|---|---|
| system | E01 | MF-04, MF-05, MF-07, MF-08, MF-09, MF-10, MF-11, MF-13, MF-15, MF-16, MF-17 |

**Implementation**\
Run the failure matrix in section 4 with deterministic barriers, an isolated database, simulated decisions and short injected test deadlines. Save the API result, actor ID, workflow version, active reservations, grant count, consumer offsets and diagnostic output for each case.

**Guardrails**\
Do not use timing luck, real credentials or manually insert the expected final result.

**Outside this step**\
Load testing, chaos platforms and live payment systems.

**Acceptance E02-AC1**\
Reproduce both cancellation outcomes, expiry without the worker, rejection, driver shortage and failure on each side of pickup. Pause Kafka, restart the publisher, replay malformed and early events and resume SSE. Assert the listed invariants separately and fail the run on missing evidence.

```bash
./scripts/demo-recovery.sh
```

### K01 · Package service images

| Owner | Requires | Requirements |
|---|---|---|
| deployment | E01 | MF-12 |

**Implementation**\
Produce one independently tagged runnable image per Go module. Use a repeatable build and document the runtime command, configuration and graceful termination expected by orchestration.

**Guardrails**\
Do not embed credentials, local database contents or signing keys in an image.

**Outside this step**\
Cluster manifests, external hosting and publishing images to a public registry.

**Acceptance K01-AC1**\
Build all eight images from a clean checkout. Start the gateway and a representative stateful service against demo infrastructure and verify health, config injection and graceful shutdown.

```bash
./scripts/verify-images.sh
```

### K02 · Configure the thesis cluster

| Owner | Requires | Requirements |
|---|---|---|
| deployment | K01 | MF-12, MF-17 |

**Implementation**\
Define Deployments, per-service ClusterIP routing, gateway Ingress, probe behavior, resources, ConfigMaps and Secret references. Supply persistent demo infrastructure and migration ordering. Run migrations once before admitting new service traffic. Deploy two gateway replicas, a working ingress controller, stream-safe proxy settings and a versioned location fixture. Set the idle timeout above the heartbeat interval.

**Guardrails**\
Do not expose private business services externally, reuse User’s signing key in verifiers, or commit real secrets.

**Outside this step**\
Production HA, autoscaling benchmarks, managed cloud and service mesh.

**Acceptance K02-AC1**\
Validate rendered manifests against a disposable cluster. Wait for schema initialization and readiness. Verify only Gateway has public ingress and a migration failure prevents rollout of its dependent service.

```bash
./scripts/verify-manifests.sh
```

### K03 · Verify rollout and recovery

| Owner | Requires | Requirements |
|---|---|---|
| deployment | K02, E02 | MF-08, MF-10, MF-11, MF-12, MF-17 |

**Implementation**\
Run the same seeded end-to-end demo through Ingress. Record image versions, order ID, correlation ID and archive evidence. Restart a consumer with work in flight and observe durable recovery. Force fresh connections through two ready gateways. Record per-replica rate counters. Remove one gateway, reconnect SSE and replay a timed-out checkout through the survivor.

**Guardrails**\
Do not bypass the gateway, rewrite status rows or ignore failed readiness or offset assertions.

**Outside this step**\
Capacity certification and production operations.

**Acceptance K03-AC1**\
GW-02, GW-04 and SSE-01. Both replicas initially see traffic. After endpoint removal the survivor serves new connections. A checkout response lost after commit replays the original order with one payment request. No progress is lost on stream recovery. All archive records converge after restart.

```bash
./scripts/verify-cluster.sh
```

## 4. Failure injection and evidence matrix

Each row corresponds to one failure case in lifecycle sections 5.1 and 5.2. E02 collects the output of the owning checks. Use disposable fixtures, test doubles for external HTTP and independent database sessions for races. Use K03 for cluster-only observations. Attach actual measured results when running the implementation.

| Case | Inject or reproduce | Owning checks | Required observation |
|---|---|---|---|
| FI-01 | Draft expires while checkout waits | O06, O02 | One order.draft-expired event, HTTP 410 and no payment request if expiry wins. |
| FI-02 | Two checkouts or lost response | O02, K03 | One immutable order and one payment request. A reused key with changed input returns 409. |
| FI-03 | Stale menu or location quote | R03, O07, O02 | 409 for changed terms, 422 for unsupported input or 503 for unavailable dependency. |
| FI-04 | Customer cancels during payment | O04, P02 | CANCELLED with no kitchen ticket, or RESTAURANT_PENDING and a 409 cancellation response. |
| FI-05 | Simulator declines or does not respond | P01, P02 | PAYMENT_FAILED on decline. While unknown, show PAYMENT_PENDING and never start the kitchen. |
| FI-06 | Restaurant rejects or never responds | R05, O05 | RESTAURANT_REJECTED with a reason and no delivery. |
| FI-07 | Driver declines, times out or goes offline during an offer | D04 | No stale reservation. A late accept returns 409. |
| FI-08 | Multiple workers compete for one driver | D02, D04 | One reservation or active delivery per driver. |
| FI-09 | No driver by the search deadline | D04, O05 | DELIVERY_FAILED with NO_DRIVER. Record any prepared food as a simulated loss. |
| FI-10 | Food ready and driver assigned race | D03, O05 | Exactly one pickup authorization for the current assignment. |
| FI-11 | Stalled kitchen or assigned driver does not arrive | D03, O05 | No duplicate assignment. An alert alone cannot authorize pickup or mark delivery complete. |
| FI-12 | Confirmed failure before pickup | D03, O05, R05 | DELIVERY_FAILED, no further pickup and no active reservation. |
| FI-13 | Confirmed failure after pickup | D03, O05 | No second pickup and no automatic replacement. |
| FI-14 | Wrong owner or driver | G01, R05, D03 | 403 for denied role or 404 for inaccessible resource. No write or event. |
| FI-15 | Rate exceeded | G03 | Rejection count increases, upstream request count stays unchanged. |
| FI-16 | One replica fails | K03 | Healthy replicas continue serving new connections. |
| FI-17 | No ready upstream, circuit open or concurrency cap reached | G03, K03 | Other service routes remain usable. |
| FI-18 | Upstream connection reset or malformed response | G02 | Logs identify upstream, request ID and error class. |
| FI-19 | Upstream deadline exceeded | G02, O02 | A retry cannot create a second order or assignment. |
| FI-20 | Database contention or outage | O02, O03 | No partial state or uncommitted outbox event is published. |
| FI-21 | Kafka unavailable or publisher crashes | B01, A02 | Restart drains backlog. Repeated publication causes one business effect. |
| FI-22 | Replayed, out-of-order or invalid event | F02, O03, O05 | No state regression or blocked unrelated order. |
| FI-23 | Notification service offline or slow SSE reader | N01, N03 | Order can complete during outage. No missing final status or cross-user replay. |
| FI-24 | Search index stale or unavailable | R03, S02, S03 | No checkout based on an outdated search price. |

### 4.1. Lifecycle checks

| Test ID | Steps | Verification focus |
|---|---|---|
| TTL-01 | O06, O02 | Draft guards at +299, +300 and +301 seconds with worker disabled |
| TTL-02 | O02 | Checkout waiting on a lock at expiry and saved success replay after expiry |
| LOC-01 | D00 | Offline fees, unknown destination and unsupported route |
| LOC-02 | O07, O02, D02 | Pickup-zone eligibility, changed price and immutable checkout |
| GW-01 | G03 | Two-token checkout burst and independent customer quotas |
| GW-02 | K03 | Two replicas, readiness removal and per-replica limits |
| GW-03 | G03 | Five failures, open circuit, isolated routes and one recovery probe |
| GW-04 | O02, K03 | Lost checkout response and cross-replica replay |
| SSE-01 | N03, K03 | Durable cursor, authorized replay and terminal status across replicas |

## 5. Coverage and evidence index

| High-level requirement | Implementation and verification steps |
|---|---|
| MF-01 | U02, U03, G01, G02, R01, O06, D03, N03, E01 |
| MF-02 | U01, U02 |
| MF-03 | G02, R03, D00, O01, O07, O02, E01 |
| MF-04 | O01, O03, O04, P02, R04, O05, E02 |
| MF-05 | P01, P02, E02 |
| MF-06 | R01, R02, R03, R04, R05, E01 |
| MF-07 | D01, D02, D04, D03, O05, E01, E02 |
| MF-08 | G03, N01, N02, N03, E01, E02, K03 |
| MF-09 | S01, S02, S03, E01, E02 |
| MF-10 | F02, U01, B01, R02, O06, O02, O03, O04, P01, R05, D02, D04, O05, N01, S01, E02, K03 |
| MF-11 | F02, A01, A02, E01, E02, K03 |
| MF-12 | F01, K01, K02, K03 |
| MF-13 | O01, O06, O07, O02, E02 |
| MF-14 | D00, O07, O02, D01, D02, E01 |
| MF-15 | D01, D02, D04, O05, E01, E02 |
| MF-16 | O01, D03, O05, E01, E02 |
| MF-17 | G02, G03, N03, E02, K02, K03 |

## 6. Definition of done for the thesis

The backend is ready to demonstrate when all baseline steps have evidence, the public API can be exercised from a clean setup, the 24 failure cases have evidence and both arrival orders produce one pickup grant, and a reviewer can trace an order across service databases using published events and correlation IDs. Keep evidence with the implementation revision. Preserve synthetic IDs and timestamps needed to reproduce the case. Keep tokens and credentials out of evidence bundles.

**Review record template**

```text
Step / requirement / acceptance ID:
Commit and modules:
Contract or invariant under test:
Fixture and failure boundary:
Commands and observed output:
Durable state, event counts or offsets:
Scope left for later steps:
```

## Historical source

The [original MealFlow design](https://docs.google.com/document/d/1H-ZmXWxpvgcUur1vD5Eo0q_3P6CGwHuE-QxbCeLgT4Y) records the earlier design. Use the linked lifecycle v2 for current business rules.
