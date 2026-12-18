# MealFlow local manual testing guide

Use the [progress tracker](spec-progress.md) to select a step. Each procedure below corresponds to its acceptance ID in the [implementation spec](../03-mealflow-implementation-spec.md#3-implementation-steps). HTTP routes and wire formats come from [LLD sections 2–3](../02-mealflow-low-level-design.md), and business outcomes from the [order lifecycle](../04-mealflow-order-lifecycle-v2.md). Failure case IDs refer to implementation spec sections 4–4.1.

Each procedure follows the implementation sequence. F01 provides the Go modules, Compose profiles and local bootstrap. Subsequent fixtures, services and acceptance commands become available as their owning steps are implemented. As each step is implemented, replace the setup guidance for that step with runnable repository commands and fixture references. If a later dependency is missing, use the owning module's local test harness or a contract fixture for that boundary. The named acceptance command and required contribution gates still apply.

## Common local setup

1. Check the implementation revision, merged prerequisites and the service modules available. Identify the selected services, fixture IDs, documented ports, Compose profiles and how to switch on test clocks or failure hooks where relevant.
2. Follow [contribution.md section 6](../contribution.md#6-run-postgresql-locally-with-docker-compose). Prepare a private local environment once. The helper populates the private file with unique synthetic credentials and preserves existing values:

   ```bash
   ./scripts/init-local-env.sh
   git check-ignore -q .env
   ```

3. Ensure any existing local credentials are set privately, then validate Compose. Use the actual Compose service names in the checkout. For example, when testing Order, start its database and any necessary dependencies:

   ```bash
   docker compose --env-file .env config --quiet
   docker compose --env-file .env up -d --wait order-db
   docker compose ps order-db
   ./scripts/bootstrap-local-db.sh order
   ```

   Run the implemented migrations and synthetic fixture seeding commands for the selected services when available. Verify runtime DB access, start the Go services (or documented containers) with the appropriate environment and check readiness. Start Kafka, Kafka UI or Elasticsearch only if the step requires them.
4. Use synthetic customer, second customer, invited owner, second owner, and driver A/B identities as needed. For HTTP tests, send requests with curl or Postman to the documented base URL and use the exact request fields from the spec and implemented contract fixtures. Through G01 and later, use Gateway for public flows. Use actual owning service URLs for tests before Gateway exists and authenticated internal clients for service-only routes.
5. On event tests, use the implemented event fixtures and local Kafka tooling. Use unique synthetic aggregate, correlation and event IDs for independent runs, then preserve IDs when replaying. Inspect Kafka by topic, key, partition and offset and inspect the owning service databases through read-only diagnostic queries. For deterministic race/recovery acceptance, use the named real-adapter test or a documented failpoint with independent sessions and synchronization barriers. Manual timing with a stopwatch does not prove a boundary race.
6. Record expected vs actual HTTP codes, state versions, expiry timestamps, row counts, event IDs, offsets, cursors and relevant failure observations. Include the implementation revision and exact commands. Report any case that could not execute. Restore stopped dependencies and workers, release test locks, close streams and stop local services when done. Preserve existing volumes and credentials.

### Example HTTP session (after O07)

Set `BASE` to the actual local Gateway URL and obtain a synthetic customer's JWT using the implemented registration/login fixtures. Keep the token in a private local shell variable named `CUSTOMER_TOKEN`. Use the seeded restaurant and food identifiers in place of example aliases if necessary.

```bash
curl -i -X POST "$BASE/orders" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"restaurantId":"r1","items":[{"foodId":"f1","quantity":2}],"delivery":{"method":"HOME_DELIVERY","destinationId":"HOME_02"}}'
```

Capture the returned order ID as `ORDER_ID` and inspect its version and expiresAt. After O07, request a quote. After O02, submit the quote with the returned ID, expected version and a unique key. For example, using the LLD's fixture quote and draft version:

```bash
curl -i -X POST "$BASE/orders/$ORDER_ID/quote" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN"

curl -i -X POST "$BASE/orders/$ORDER_ID/checkout" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-checkout-42' \
  -d '{"quoteId":"q1","expectedVersion":1}'

curl -i "$BASE/orders/$ORDER_ID/history" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN"
```

Substitute the actual quoteId and draftVersion before checkout. Reuse the key and exact payload only to replay the same operation. For N03 and later, open a stream in a second terminal and reconnect with the last observed cursor:

```bash
curl -N "$BASE/notifications/stream" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN"

curl -N "$BASE/notifications/stream" \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H "Last-Event-ID: $LAST_EVENT_ID"
```

Set `LAST_EVENT_ID` to an actual cursor from the first connection. Keep tokens out of saved evidence.

## Foundation, identity and gateway

### F01

**Repository and local harness · F01-AC1**

- From a fresh checkout run `./scripts/init-local-env.sh`, then the acceptance command below. It starts all seven DBs and Kafka, bootstraps the restricted runtime roles, checks authentication and cross-service denial, checks Kafka and runs the eight standalone module smoke tests. Gateway has no DB.
- Run `make check`. Restart User's database using `docker compose --env-file .env restart user-db`, wait with `docker compose --env-file .env up -d --wait user-db`, then rerun `./scripts/bootstrap-local-db.sh user`. Verify the original runtime role works. Inspect the [F01 evidence](evidence/F01.md) for the observed checks.

Acceptance command (quiet configuration validation per contribution.md)

```bash
docker compose --env-file .env config --quiet && ./scripts/verify-local-bootstrap.sh
```

### F02

**Envelope contract and example fixtures · F02-AC1**

- Run fixture validation locally from the contracts area. Inspect one fixture of each required event type and check the topic, key, IDs, event schema version, aggregate version, correlation and causation fields.
- Feed missing-ID, unsupported schema, duplicate, reversed-order and malformed-byte fixtures into the validator. Valid fixtures match producer/consumer contracts; malformed bytes are retained for archive tests. Kitchen messages lack destination data, offers reveal only permitted zones, and fixtures contain no credentials.

Acceptance command

```bash
./scripts/verify-event-fixtures.sh
```

### U01

**User database and single-use registration · U01-AC1**

- Start User PostgreSQL and seed a synthetic invitation. Use the registration repository/application harness with two independent synchronized connections to register two distinct emails using that same invitation. Check one user, one consumed invitation and one `user.registered` outbox row.
- Try registration with an unused invitation and an already registered email. Confirm failure and reuse that invitation with a fresh email. Inspect persisted role and reserved ID and verify rollback of the failed invitation claim.

Acceptance command

```bash
(cd user-service && go test -count=1 -v -run '^TestRegistrationAtomicity$' ./...)
```

### U02

**Registration HTTP contract · U02-AC1**

- Send `POST /auth/register` using customer and invited-driver contract fixtures. Both valid requests return 201 with server-assigned roles; verify their IDs and roles in User storage. Try specifying a privileged role without an invitation and verify privileged access is not granted.
- Submit a duplicate email, expired invitation and reused invitation. Observe the contract errors and verify no extra users or events. Inspect sanitized response and registration event fields for absence of hashes, passwords and invite secrets.

Acceptance command

```bash
(cd user-service && go test -count=1 -v -run '^TestRegisterHTTP$' ./...)
```

### U03

**Login and JWT verification contract · U03-AC1**

- Register and call `POST /auth/login` with valid credentials. Inspect the returned token's claims privately, verify signature with the public key and compare subject, role, issuer, audience and expiry to the account and fixtures.
- Attempt login with an unknown email and a wrong password for a known email. Compare public failures. Use the injected clock and expired/wrong-audience token fixtures to verify rejection. Gateway receives only public verification material.

Acceptance command

```bash
(cd user-service && go test -count=1 -v -run '^TestLoginJWT$' ./...)
```

### G01

**Gateway public and protected routing · G01-AC1**

- Start Gateway, User and the local stub downstreams required for unfinished routes. Call login/register and public catalog reads without a JWT. Call a protected owner route without a token (401), with a customer token (403) and with an owner token (forwarded).
- Send forged identity headers with a valid token, then try internal quote/archive routes through Gateway. Inspect stub requests and counts to confirm denied calls were never proxied, forged identity removed and verified identity propagated.

Acceptance command

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayPolicy$' ./...)
```

### G02

**Reverse proxy, budgets and safe forwarding · G02-AC1**

- Configure a local checkout stub to record requests and stall after receipt. Send a checkout through Gateway with a key. Confirm one upstream call, unchanged key, cancellation after the ordinary request budget and 504.
- Reset the upstream before headers and check 502. Attempt to forge a proxy destination or send oversized input. Check rejection, fixed upstream routing and sanitized logs with request ID. Use a streaming stub to verify streaming follows its independent path.

Acceptance command

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayTimeout$' ./...)
```

### G03

**Rate limits, circuit isolation and SSE transport · G03-AC1**

- Against one local Gateway replica, exhaust the checkout burst using one customer and frozen time. The next request gets 429 with Retry-After; the upstream count does not increase. A second customer still has quota.
- Induce five failures for a single upstream, observe its breaker open and 503, and verify another route still works. Advance the test clock ten seconds and allow exactly one recovery probe. Keep a test SSE stream open beyond the ordinary request deadline. Inspect caps, 429 counts and breaker transitions (GW-01, GW-03).

Acceptance command

```bash
(cd api-gateway && go test -count=1 -v -run '^TestGatewayTrafficControls$' ./...)
```

### B01

**Transactional outbox publisher · B01-AC1**

- Start User DB and Kafka; register a user, inspect its unpublished outbox record, and stop the publisher at the failpoint after broker acknowledgment but before marking published. Restart it and inspect Kafka for replay of the same stable event ID.
- Start two publisher instances. Observe only one active leader under ordinary operation and no aggregate ordering regression. Verify the outbox is marked after acknowledgment and business state is intact (FI-21).

Acceptance command

```bash
(cd user-service && go test -count=1 -v -run '^TestOutboxRecovery$' ./...)
```

## Catalog, locations and Order

### R01

**Restaurant ownership, seeded catalog and public reads · R01-AC1**

- Seed two restaurants with distinct owners, hours, available/unavailable foods and pickup ID REST_01. Register the invited owner. Call `GET /owner/restaurants`, `GET /restaurants/{id}` and `GET /restaurants/{id}/menu`.
- Verify owned restaurants only, the correct restaurant's active items, stable pagination and exclusion of unavailable/archived or foreign items. Compare seed identities with the local Restaurant DB.

Acceptance command

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestPublicCatalog$' ./...)
```

### R02

**Owner menu and description commands · R02-AC1**

- Use two owner sessions and the seeded restaurant. Create food using a stable food ID, replay the same create, then PATCH from two synchronized requests with the same expected version. Verify one creation and one winning version increment, with one catalog event for the winning update.
- Try modification using the second owner's token; observe denial and zero writes/events. Archive with DELETE, confirm it disappears from the public menu and the retained row has an archive flag. Check source versions in Kafka.

Acceptance command

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestOwnerCatalogRace$' ./...)
```

### R03

**Authoritative checkout quote · R03-AC1**

- With the authenticated Order-to-Restaurant test client, call `POST /internal/restaurants/{id}/quote` for two active items during configured hours. Check currency, authoritative integer prices, options, pickup ID and menu snapshot/version.
- Repeat at a closed time, with an archived item and with food from another restaurant. Each bad quote fails entirely; verify no stock reservation, table mutation or outbox result. The public Gateway cannot access the internal route.

Acceptance command

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestQuoteConsistency$' ./...)
```

### D00

**Offline location fixtures and route quote · D00-AC1**

- Start Delivery with the seeded location fixture and external location access disabled. Using the internal client, call `POST /internal/delivery/quote` for REST_01 to HOME_01 and HOME_02.
- Expect 250 and 450 EUR cents, 8 and 15 minutes, and a route version. HOME_03 gives 422 OUTSIDE_DELIVERY_ZONE; an unknown ID gives 422 INVALID_LOCATION. In an isolated configuration, corrupt or remove the fixture and verify readiness fails (LOC-01).

Acceptance command

```bash
(cd delivery-service && go test -count=1 -v -run '^TestOfflineRouteQuote$' ./...)
```

### O01

**Order persistence and transition rules · O01-AC1**

- Apply the Order migrations to an empty local DB and an existing fixture. Inspect constraints and exercise the LLD section 6 matrix through the owning module harness, including invalid transitions and separate order/kitchen/delivery states.
- Apply food-ready first, then assignment, and repeat with reversed arrival. Each independent order reaches pickup authorization once only after both facts; EXPIRED and CANCELLED cases stay terminal. Verify history/version/grant counts.

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestOrderTransitions$' ./...)
```

### O06

**Editable drafts and absolute expiration · O06-AC1**

- As a customer, `POST /orders`, inspect DRAFT and expiresAt, then `PATCH /orders/{id}` with the correct expectedVersion at +299 s using the test clock. The expiry remains creation time plus exactly 300 s. Verify customer reads/history and deny a different customer.
- Disable the expiry worker. On independent drafts attempt edit/mutation at +300 and +301 s; expect 410 DRAFT_EXPIRED. Restore the worker and check exactly one expiry fact and history transition per expired draft, zero payment requests and no deadline extension (TTL-01, FI-01).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestDraftExpiry$' ./...)
```

### O07

**Assemble and invalidate customer quotes · O07-AC1**

- Seed two 1200-cent units of food and HOME_02, create a draft and call `POST /orders/{id}/quote`. Expect 2400 subtotal, 450 fee, 2850 total, correct currency, quote ID, version and a validity no later than draft expiry.
- Edit the destination while a quote call is paused, release the call and confirm stale quote is rejected. Edit after a successful quote to invalidate it. Stop a quote dependency and retry; expect the specified dependency failure and unchanged draft deadline, with no payment event (LOC-02, FI-03).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestDraftQuote$' ./...)
```

### O02

**Checkout, replay and expiry races · O02-AC1**

- Quote a draft and submit `POST /orders/{id}/checkout` using its quoteId, expectedVersion and Idempotency-Key. Repeat the same request and verify the saved result and exactly one immutable order snapshot/payment request. Reuse the key with a changed request and expect 409.
- With independent drafts and test clocks, check +299, +300 and +301 s; the latter two return 410. Hold the Order row lock across expiry, race two keys and race the same key. Verify only one winning checkout and replay after its original deadline.
- Change menu/route terms before checkout and require fresh confirmation; change the catalog after checkout and verify the frozen total and history remain intact (TTL-01, TTL-02, LOC-02, GW-04, FI-01–03).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestCheckoutIdempotency$' ./...)
```

### O03

**Inbox, pending inputs and replay worker · O03-AC1**

- Start local Order and Kafka. Publish a valid input before its predecessor and redeliver the identical envelope. Inspect receipt/pending tables for one durable pending row and no premature effect.
- Publish the prerequisite and observe one transition, pending row removal and contiguous offset advancement. Use a handler rollback failpoint and verify retry; send malformed input into diagnostics, with unrelated orders still progressing (FI-20, FI-22).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestDeferredEvent$' ./...)
```

### O04

**Cancellation cutoff and approval handling · O04-AC1**

- Checkout an order and use the Order harness/Kafka payment fixtures, since the simulator is not implemented yet at this step. Race `POST /orders/{id}/cancel` against a matching authorization in both commit orders using barriers. If cancellation wins, expect CANCELLED and no handoff; if approval wins, expect RESTAURANT_PENDING, one handoff and a 409 cancel response.
- Submit a decline and verify PAYMENT_FAILED; submit mismatched amount/currency or a late approval and verify quarantine or ignored terminal outcome. Inspect the handoff event for absence of destination data (FI-04, FI-05).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestCancelAuthorizationRace$' ./...)
```

## Payment, kitchen and delivery

### P01

**Deterministic approval simulator · P01-AC1**

- Start Payment, PostgreSQL and Kafka. Send checkout fixtures for approval and decline decisions and consume the resulting payment facts. Replay each original envelope and publish the same attempt with a different event ID.
- Verify one persisted decision and one logical result per attempt/order, matching amount/currency and stable attempt ID. Send inconsistent terms and inspect diagnostics. Create only a draft and confirm it generated no decision.

Acceptance command

```bash
(cd payment-service && go test -count=1 -v -run '^TestPaymentDecision$' ./...)
```

### P02

**Missing decisions and late outcome recovery · P02-AC1**

- Start Order and Payment with Kafka. Hold an approval across customer cancellation and then release it; no kitchen handoff may result after CANCELLED.
- Pause publication after Payment commits its decision, run Order reconciliation through the internal lookup, then replay the published outcome. Verify at most one handoff. Make Payment unreachable and observe bounded retries, a diagnostic and unchanged PAYMENT_PENDING rather than a fabricated decline (FI-04, FI-05).

Acceptance command

```bash
./scripts/verify-payment-reconciliation.sh
```

### R04

**Kitchen ticket intake · R04-AC1**

- Publish a valid `order.restaurant-requested` fixture to Restaurant; replay using the same and a new event ID. Inspect the owner queue and stored ticket, item snapshot, two-minute demo deadline, owner recipient and `restaurant.ticket-created` count.
- Modify the catalog after ticket intake and verify the snapshot is stable. Draft/payment events do not directly open tickets, and destination or delivery instructions are absent.

Acceptance command

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestKitchenIntake$' ./...)
```

### R05

**Owner decisions, preparation and ticket expiry · R05-AC1**

- Use the owning restaurant token and `POST /owner/restaurants/{id}/orders/{orderId}/{action}` with accept, start-preparation and ready. Verify ACCEPTED → PREPARING → READY. Try ready before a valid predecessor, and attempt an action with another owner; check rejection and zero effects.
- For separate pending tickets race accept/reject/timeout using test-clock/barrier fixtures. Verify one decision and timeout rejection on unanswered tickets. Replay `order.kitchen-cancellation-requested` twice, checking one acknowledgement and prior preparation state retained (FI-06, FI-12, FI-14).

Acceptance command

```bash
(cd restaurant-service && go test -count=1 -v -run '^TestKitchenTransitionRace$' ./...)
```

### D01

**Driver availability and durable delivery intake · D01-AC1**

- Seed driver A in pickup zone A and driver B in zone B. Set availability through `PUT /driver/availability`; a forged identity cannot change the other driver's state.
- Publish `order.delivery-requested` twice with distinct event IDs. Confirm one WAITING_FOR_DRIVER delivery and an unchanged absolute five-minute dispatch deadline. Publish a food-ready-only fixture for another order and ensure no delivery is created. Inspect delivery detail access scope.

Acceptance command

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDeliveryIntake$' ./...)
```

### D02

**Concurrent matching and offer reservation · D02-AC1**

- Set one eligible zone-A driver and one idle zone-B driver AVAILABLE. Start two match workers against two waiting deliveries originating in A. With a barrier, inspect offers and driver availability.
- Expect one PENDING offer to the A driver, OFFERED state, no automatic assignment and the other delivery waiting. Hold a driver lock to exercise SKIP LOCKED; verify no immediate failure and offer expiry capped by the remaining search time (LOC-02, FI-08).

Acceptance command

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDispatchContention$' ./...)
```

### D04

**Driver consent, expiry and search deadline · D04-AC1**

- Use `GET /driver/offers` and `POST /driver/offers/{offerId}/{action}` for decline and accept. Decline A's offer, then offer to a second eligible pickup-zone driver B. Verify B's acceptance creates one assignment, BUSY driver and assignment event.
- In separate cases race accept with expiry/offline, verify only one decision and no stale reservation; late accept returns 409. Stop the worker during expiry and restart it. At dispatch deadline, expect one NO_DRIVER result, no pending offers and released reservation (FI-07–09).

Acceptance command

```bash
(cd delivery-service && go test -count=1 -v -run '^TestOfferConsentAndExpiry$' ./...)
```

### D03

**Assignment-scoped pickup and fulfilment · D03-AC1**

- As the assigned driver try `POST /driver/deliveries/{id}/pickup` before a grant; expect 409, and deny a different driver. Publish a matching `order.pickup-authorized` fixture twice, then drive pickup, start and complete commands. Confirm legal transitions, one release to AVAILABLE and no access from a wrong driver.
- Exercise separate pre- and post-pickup fail commands through the same route family. Verify stage/reason, revoked grant and driver release for both; review entry only after pickup. An old grant or diagnostic alert cannot authorize pickup (FI-10–14).

Acceptance command

```bash
(cd delivery-service && go test -count=1 -v -run '^TestDriverFulfilment$' ./...)
```

### O05

**Parallel kitchen and driver workflow · O05-AC1**

- Start Order with Restaurant and Delivery or their versioned fixtures. Accept a restaurant ticket and observe one delivery request before food readiness. Run food-first, assignment-first and simultaneous fact cases with barriers.
- Inspect customer progress/history: both independent facts appear, and exactly one grant is emitted for the current assignment. Replay an early pickup fact then supply the prerequisite; verify eventual one effect. Fail one order before pickup and another after pickup; only the former requests kitchen cancellation. Replay a delivered fact and check one `order.delivered` popularity source. Late facts cannot revive terminal orders (FI-09–13, FI-22).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestOrderLifecycleReplay$' ./...)
```

## Archive, notifications and search

### A01

**Full-fidelity archive storage · A01-AC1**

- With Order PostgreSQL, ingest a fixture containing an unknown nested field and malformed binary bytes through the archive storage harness. Read back the stored raw bytes and metadata and compare exactly to the originals.
- Store the same Kafka coordinate twice, then store the same valid event ID at a new offset. Confirm one observation per distinct coordinate and one logical valid event record. Check diagnostic flags and absence of a public raw-archive route.

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestArchiveBytes$' ./...)
```

### A02

**Archive consumer and timeline inspection · A02-AC1**

- Start the independent archive consumer using all six domain topics. Pause its DB writer and publish valid/malformed/valid records in a controlled partition. Observe workflow progress continuing while the archive group cannot advance past the uncommitted record.
- Resume and restart the consumer. Compare original bytes, distinct coordinates and logical IDs. Inspect contiguous committed offsets, ordering of internal timeline results and order/correlation/causation IDs (FI-21, FI-22).

Acceptance command

```bash
(cd order-service && go test -count=1 -v -run '^TestArchiveRecovery$' ./...)
```

### N01

**Recipient-scoped notification creation · N01-AC1**

- Publish valid progress, ticket-created and offer-created fixtures twice. Query each recipient's `GET /notifications` and observe one message per expected source, recipient and channel. Publish a notification outcome back; no new notification should appear.
- Call `POST /notifications/{id}/read` twice and compare persisted first-read timestamp. Try reading another user's message/ID and confirm denial, no cross-recipient data exposure and no extra outbox event (FI-23).

Acceptance command

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationInbox$' ./...)
```

### N02

**Recoverable simulated delivery worker · N02-AC1**

- Run the simulated sender worker, trigger the failpoint after durable send receipt but before finalization, then expire the lease and restart. Inspect the stable delivery ID, one simulated receipt and one committed success event.
- Run a separate permanent-failure fixture through the bounded retry limit. Observe the failure record/event and verify stale lease holders cannot finalize. No real SMS or email is sent.

Acceptance command

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationLeaseRecovery$' ./...)
```

### N03

**Recipient SSE and replay across replicas · N03-AC1**

- Open `GET /notifications/stream` for a customer, capture a cursor and disconnect during assignment. Persist a newer event using another Notification instance. Resume with Last-Event-ID through Gateway and confirm ordered authorized replay and final status.
- Send duplicate/stale order versions, try a different recipient and a cursor outside retention, and let the JWT expire. Observe deduplicated/non-regressing state, no cross-user data, safe snapshot resync and stream closure. Check heartbeat/slow-reader behavior and durable cursor (SSE-01, FI-23).

Acceptance command

```bash
(cd notification-service && go test -count=1 -v -run '^TestNotificationStreamReplay$' ./...)
```

### S01

**Recoverable catalog projection · S01-AC1**

- Start Search PostgreSQL and publish catalog fixture versions 3, 5 (archived), 4, then 5 again. Inspect projected source versions, archived state, receipt and indexing jobs. Version 4 cannot resurrect the item and replay creates no second effect.
- Publish a restaurant change and observe increased document versions for its affected foods, with projection and jobs committed together.

Acceptance command

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchProjectionVersions$' ./...)
```

### S02

**Versioned indexing and catalog search · S02-AC1**

- Start Elasticsearch and Search workers, index an active item, then its tombstone. Deliver an older job after the tombstone. Interrupt Elasticsearch/indexing, submit a fresh catalog change, restart and wait for durable jobs to finish.
- Call public `GET /search` with exact, fuzzy and filtered fixture queries; compare expected IDs, stable page ordering and hidden archived items. Inspect index versions and completed leases; no lost jobs or stale resurrection (FI-24).

Acceptance command

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchIndexRecovery$' ./...)
```

### S03

**Popularity and index rebuild · S03-AC1**

- Publish the same `order.delivered` event twice and compare item popularity. Expect one increment. Start a rebuild to a fresh index while updating an active food and archiving another.
- After validation and alias swap, compare projection counts, search results and tombstones. Force a separate rebuild validation failure and confirm the old alias remains usable (FI-24).

Acceptance command

```bash
(cd search-service && go test -count=1 -v -run '^TestSearchRebuild$' ./...)
```

## System demonstrations and deployment

### E01

**Two successful delivery timelines · E01-AC1**

- Start the full local stack. Seed a customer, owner and two invited drivers in the pickup zone. Through Gateway, create/edit/quote/checkout an order, replay the same checkout, accept the ticket, have driver A decline and B accept.
- Run two separate orders with food-ready and driver assignment arriving in opposite orders. As B, pickup after both facts, start and complete. Capture customer SSE, history, archive and popularity queries via bounded polling.
- For each order verify one approval, ticket, delivery, assignment, pickup grant and completion, B back AVAILABLE, customer DELIVERED, both progress facts visible and popularity incremented once. Preserve the order and correlation IDs for evidence.

Acceptance command

```bash
./scripts/demo-success.sh
```

### E02

**Failure injection and recovery evidence · E02-AC1**

- Reuse the E01 local setup with isolated synthetic fixtures and the failure hooks from the earlier steps. Run all FI-01–FI-24 cases from spec section 4, with TTL/LOC/GW/SSE checks as applicable. FI-16 and cluster-only GW cases use the local disposable cluster once K02 exists; record them as pending until K03 if the cluster is unavailable.
- Include both cancellation outcomes, expiry with worker disabled, rejection, no driver, failure before/after pickup, paused Kafka and publisher restart, malformed/early/duplicate events and SSE resume. For each case record actual codes, actor/aggregate IDs, state versions, inactive reservations, grants, offsets and diagnostics against the matrix. Missing required evidence keeps the case open.

Acceptance command

```bash
./scripts/demo-recovery.sh
```

### K01

**Package service images · K01-AC1**

- From a clean checkout, use the documented build command and verify all eight service images are individually tagged and runnable. Inspect image metadata/layers for absence of secret material without exposing secrets in output.
- Start Gateway and a representative stateful service with demo dependencies, runtime configuration injection and health checks. Stop them gracefully and verify the local DB data survives.

Acceptance command

```bash
./scripts/verify-images.sh
```

### K02

**Configure the thesis cluster · K02-AC1**

- Use a disposable local Kubernetes cluster with a functioning Ingress controller. Render and validate manifests against it. Load synthetic Secret values privately, configure persistent demo dependencies and run migrations before admitting service traffic.
- Observe initialized schemas, ready pods, two Gateway replicas and only Gateway reachable via Ingress. Inspect resource/probe settings, stream proxy configuration and location fixture version. In an isolated test induce a migration failure and verify the dependent service cannot become ready.

Acceptance command

```bash
./scripts/verify-manifests.sh
```

### K03

**Verify rollout and recovery · K03-AC1**

- In the K02 local cluster, run E01 through Ingress. Observe both ready Gateway replicas receiving fresh connections, their separate quota counters, and the complete archive timeline with image/order/correlation IDs.
- Restart a consumer with work in flight, remove one Gateway from ready endpoints, reconnect SSE to the surviving Gateway and replay a checkout whose response was lost after commit. Verify original order ID, one payment request, no missing final progress, continued new connections and converging archive/offsets (GW-02, GW-04, SSE-01, FI-16–17).

Acceptance command

```bash
./scripts/verify-cluster.sh
```
