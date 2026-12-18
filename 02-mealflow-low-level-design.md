# MealFlow low-level design

**Technical contracts · 18 December 2026 · Lifecycle v2**

[High-level requirements](01-mealflow-high-level-design.md) · [Implementation steps](03-mealflow-implementation-spec.md) · [Business lifecycle](04-mealflow-order-lifecycle-v2.md)

## 1. Module and consistency model

Each of the eight modules owns its executable under `cmd/<service>`. Keep transport decoding in `internal/api`, use cases and transaction boundaries in `internal/application`, business rules in `internal/domain`, SQL access in `internal/repository`, and Kafka adapters in `internal/messaging`. Use the source layout only where the module needs that responsibility. Pass request context through calls. Define narrow interfaces at the consuming boundary. Return typed domain errors and translate them in the transport adapter.

Use Go 1.27.x, Chi, pgx/v5 with pgxpool, sqlc, golang-migrate, franz-go, slog and the official Elasticsearch Go client. Each stateful module has its own database, SQL migrations and generated queries. Keep network I/O outside PostgreSQL transactions. Generate and verify SQL in the module containing the queries.

Keep each workflow owner inside its service. In Order, application use cases call draft, quote and transition logic. In Delivery, the same database transaction coordinates driver, offer and assignment repositories. All service-to-service HTTP calls use authenticated internal identities and fixed paths. Neither a public JWT nor a supplied customer ID grants internal access.

## 2. HTTP boundary and wire contracts

| Caller | Method and path | Success and guard |
|---|---|---|
| Public | POST /auth/register, POST /auth/login | 201 account or 200 token. User assigns role. |
| Public | GET /restaurants/{id}, GET /restaurants/{id}/menu, GET /search | 200 active results, stable pagination. |
| CUSTOMER | POST /orders | 201 DRAFT, version and expiresAt. Incomplete drafts allowed. No payment request. |
| CUSTOMER | PATCH /orders/{id} | 200 new version. Check expectedVersion and owner. Invalidate previous quotes. |
| CUSTOMER | POST /orders/{id}/quote | 200 quote tied to live version, customer and order. Require complete items and destination. |
| CUSTOMER | POST /orders/{id}/checkout | 200 PAYMENT_PENDING with stable ID after commit. Require quoteId, expectedVersion and Idempotency-Key. |
| CUSTOMER | GET /orders, GET /orders/{id}, GET /orders/{id}/history, POST /orders/{id}/cancel | 200 own data. Cancel only a live draft or PAYMENT_PENDING. |
| RESTAURANT_OWNER | GET /owner/restaurants, PATCH /owner/restaurants/{id} | Scope to owner subject. Version profile edits. |
| RESTAURANT_OWNER | GET or POST /owner/restaurants/{id}/foods, PATCH or DELETE /owner/restaurants/{id}/foods/{foodId} | 201 create via stable food ID, 200 update or archive. |
| RESTAURANT_OWNER | GET /owner/restaurants/{id}/orders, POST /owner/restaurants/{id}/orders/{orderId}/{action} | accept, reject, start-preparation, ready. Check restaurant and ticket together. |
| DRIVER | PUT /driver/availability, GET /driver/offers, POST /driver/offers/{offerId}/{action} | accept or decline own current offer. Return only live offers. |
| DRIVER | GET /driver/delivery, POST /driver/deliveries/{id}/{action} | pickup, start, complete, fail. Validate the assignment on every action. |
| Signed-in recipient | GET /notifications, POST /notifications/{id}/read, GET /notifications/stream | Recipient-scoped inbox, idempotent mark-read and SSE. |
| Order only | POST /internal/restaurants/{id}/quote, POST /internal/delivery/quote | Menu snapshot followed by seeded route terms. |
| Order only | GET /internal/payments/by-order/{id} | Return the stored outcome envelope or 404 when no decision exists. |
| Delivery only | GET /internal/orders/{id}/delivery-details | Resolve opaque reference to the frozen synthetic destination and instructions. |

**Errors.** Use a body such as `{"error":{"code":"DRAFT_EXPIRED","requestId":"req-7"}}`. Return 400 for malformed requests or a missing required key, 401 for invalid credentials, 403 for denied roles and 404 for absent or concealed resources. Return 409 for conflicting state, stale quote, version or idempotency mismatch, 410 for expired drafts, 422 for invalid business input and 429 with Retry-After for a depleted bucket. Gateway uses 502 for a broken response, 503 for known unavailability and 504 for an upstream deadline before headers. No second response may follow streamed headers.

### 2.1. Customer example

Create a draft with POST /orders. IDs in examples are fixture aliases. The subject comes from the signed token.

```json
{
  "restaurantId": "r1",
  "items": [{"foodId": "f1", "quantity": 2, "note": "No onions"}],
  "restaurantNote": "Extra sauce",
  "delivery": {"method": "HOME_DELIVERY", "destinationId": "HOME_02", "instructions": "Ring once"}
}
```

With a draft created at 12:00 UTC and quoted at 12:01, two 1200-cent items and the A to B route produce this quote.

```json
{
  "orderId": "ord-42", "draftVersion": 1, "quoteId": "q1",
  "subtotalMinor": 2400, "deliveryFeeMinor": 450, "totalMinor": 2850,
  "currency": "EUR", "routeVersion": 1, "estimatedMinutes": 15,
  "validUntil": "2026-12-18T12:05:00Z"
}
```

Checkout sends `{"quoteId":"q1","expectedVersion":1}` with an Idempotency-Key. Persist a canonical fingerprint of method, operation, order ID and normalized business fields. Exclude transport headers and request timestamps. For retriable mutations store status and response in the same commit as the write. A saved result is available only to its authenticated actor. A repeated key with different input returns 409. A new key for an already checked-out order also returns 409.

## 3. Event contracts

Use the six domain topics `mealflow.{user,order,payment,restaurant,delivery,notification}.events.v1` (expand the braces into six names). Partition order-related records by order ID. Key standalone catalog, registration and driver availability events by restaurant ID, user ID and driver ID respectively. Each consuming use case has a stable group name. The archive group subscribes to all six topics independently of the workflow.

```json
{
  "eventId": "evt-73",
  "eventType": "payment.authorized",
  "eventVersion": 1,
  "occurredAt": "2026-12-18T12:02:00Z",
  "producer": "payment-service",
  "aggregateId": "pay-9",
  "aggregateVersion": 1,
  "orderId": "ord-42",
  "partitionKey": "ord-42",
  "correlationId": "corr-42",
  "causationId": "evt-payment-requested",
  "payload": {"paymentId":"pay-9","attemptId":"attempt-42","amountMinor":2850,"currency":"EUR","resultCode":"APPROVED"}
}
```

**Contract defaults for producer/consumer fixtures.** Keep event schema version separate from the version of a mutable aggregate. Keep the same event ID on outbox retry. Commit a sample of each published event with its producer and consumer tests.

### 3.1. Routing and payloads

Order-related messages include orderId in the envelope. Identify each source stream by producer, aggregate type and aggregateId. A version can produce several facts with different event IDs. Use an ordinal within a commit for publisher ordering. Compare versions within a single projection. Never discard an independent fact just because another source reached a greater version.

| Type | Producer → target | Payload beyond envelope |
|---|---|---|
| user.registered | User → archive | User ID and assigned role only |
| restaurant.profile-updated, food-item.created, food-item.updated, food-item.archived | Restaurant → Search | Public snapshots, source version, parent restaurant ID and archived flag |
| order.draft-expired, order.cancelled | Order → archive | Reason and order version |
| order.payment-requested | Order → Payment | Stable attemptId, total amountMinor and currency |
| payment.authorized, payment.failed | Payment → Order | Decision ID, attemptId, amountMinor, currency and safe result code |
| order.restaurant-requested | Order → Restaurant | Restaurant ID, item snapshots with options and quantities, kitchen notes |
| restaurant.ticket-created | Restaurant → Notification | Ticket ID, restaurant ID, owner recipient and response deadline |
| restaurant.order-accepted, restaurant.order-rejected | Restaurant → Order | Ticket ID, restaurant ID, ticket version and reason if rejected |
| restaurant.preparation-started, restaurant.food-ready, restaurant.ticket-cancelled | Restaurant → Order | Ticket ID, restaurant ID, version and safe outcome. Omit destination. |
| order.delivery-requested | Order → Delivery | Pickup ID, pickup and destination zones, frozen route version and opaque delivery reference |
| delivery.offer-created | Delivery → Notification | Target driver, offer ID, expiry, pickup and destination zones |
| delivery.driver-assigned | Delivery → Order | Delivery, driver and assignment IDs |
| order.pickup-authorized | Order → Delivery | Delivery and assignment IDs for a single pickup grant |
| delivery.order-picked-up, delivery.started, delivery.completed | Delivery → Order | Delivery, driver and assignment IDs, delivery version |
| delivery.failed | Delivery → Order | Delivery ID, optional assignment, stage, reason and whether pickup occurred |
| order.kitchen-cancellation-requested | Order → Restaurant | Restaurant and ticket IDs with pre-pickup failure reason |
| order.progress-updated | Order → Notification | Customer recipient, orderVersion, order, kitchen and delivery statuses, safe reason code |
| order.delivered | Order → Search | Restaurant ID and ordered food IDs with quantities for popularity |
| notification.created, notification.delivery-succeeded, notification.delivery-failed | Notification → archive | Notification ID, channel and safe result |

Archive subscribes independently to all six topics. Draft edits, driver availability changes and offer closures can be recorded through versioned audit facts on their owning topics. Keep secrets and delivery instructions out of published bytes. Only the assigned driver can read the resolved instructions. Kitchen notes are synthetic. Do not copy the full order into any event.

## 4. Transaction and messaging primitives

| Operation | Atomic unit | Recovery rule |
|---|---|---|
| Domain command | Guard/lock aggregate, apply transition, increment version, add history and outbox, commit | Conflicting update returns a domain result. Transient DB error rolls back the entire unit |
| Outbox publish | One active publisher per service using a session advisory lock on a dedicated connection. Order by aggregate version and ordinal | Publish outside the write transaction, then mark success after broker acknowledgment. Stop on lost leadership. Crash may redeliver the same event |
| Workflow consume | Insert receipt unique on (consumer_name,event_id) with ON CONFLICT DO NOTHING RETURNING. Persist effect or pending input in that same transaction | Advance contiguous partition offsets after commit. A duplicate receipt produces no new effect |
| Queue worker | Claim eligible jobs in a short transaction with FOR UPDATE SKIP LOCKED, store lease owner/token and expiry | External work runs after commit. Finalization checks the current lease token. Stale workers cannot overwrite a later result |
| Archive consume | Insert raw record and metadata, using unique coordinates and a separate valid-event index | Persist malformed bytes by coordinates and flag them. Storage outage stalls this partition’s archive offset. Other groups continue |

Use READ COMMITTED by default. A unique constraint arbitrates a concurrently created row. A conditional UPDATE is enough for one guarded transition. Use SELECT FOR UPDATE when several decisions depend on the same row. Retry the full transaction on deadlock or serialization failure with bounded backoff and the same command identity. Keep HTTP deadlines, worker leases, lock timeouts and retry limits configurable and explicit.

**Durable deferral.** Record the original input, dependency, retry time and attempt count with the receipt. An internal worker locks that pending record, applies it and removes it in the same commit. It must not reject its own work as a broker duplicate. Invalid schemas and exhausted retries go to a durable diagnostic queue with original coordinates, bytes and a safe reason. A replay uses the original identity and a controlled pending-work path. A rolled-back write cannot advance the partition offset.

## 5. Service mechanics

### 5.1 API Gateway

The gateway routes POST /auth/register and POST /auth/login to User Service. User Service creates accounts with one server-assigned role: CUSTOMER, RESTAURANT_OWNER, or DRIVER. After successful login it issues a short-lived signed JWT containing the account ID (sub), role, issuer, audience, and expiry. The client sends it as an Authorization: Bearer token on each protected request and signs in again when it expires.

For each protected request the gateway validates the signature, issuer, audience, and expiry, then checks the HTTP method and route against the role's permissions. It returns 401 when authentication fails and 403 when the role does not allow the operation. Read-only catalog search and public restaurant and menu reads are available without signing in.

The gateway forwards the verified token to the internal service. The gateway and internal services verify it with the User Service public key. Services use the signed account ID and role and their own data to enforce resource permissions.

```mermaid
flowchart TD
    A["HTTP and SSE clients"] --> B["Ingress controller or edge load balancer"]
    B --> C["Gateway replica 1"]
    B --> D["Gateway replica 2"]
    C --> E["Kubernetes Service for the selected route"]
    D --> E
    E --> F["Ready backend pod 1"]
    E --> G["Ready backend pod 2"]
```

The example shows one target service. Each backend has its own internal Service. The ingress controller routes traffic to ready gateway replicas. The gateway reverse-proxies an allowlisted method and path to a fixed internal Service DNS name. Kubernetes networking distributes new upstream connections to ready endpoints. Keep-alive, HTTP/2 and SSE may reuse a connection, so equal per-request distribution is not an acceptance criterion. Do not implement a competing pod list in Go.

For a local demo without cluster networking, run one gateway and one upstream per service. Use two gateway replicas behind a local reverse proxy or a test cluster for balancing and failover experiments. A local cluster needs an installed ingress controller or equivalent edge proxy.

**Request handling**

1. Terminate TLS at the trusted edge. Accept forwarded client addresses only from trusted proxies. Generate a request ID, limit header and body sizes, normalize the route and reject unlisted methods or destinations. Never expose internal quote or diagnostic routes.
2. Apply an inexpensive IP limit before expensive authentication. Verify signed JWT claims on protected routes. Remove client-supplied identity headers. Check role, then apply a second bucket keyed by authenticated subject and route group. The backend still checks resource ownership.
3. Use Go httputil.ReverseProxy with Rewrite and a fixed upstream mapping. Propagate deadlines, cancellation and correlation IDs. Do not log bearer tokens, exact addresses, free-form notes or passwords.
4. Use a bounded upstream connection pool, a per-service concurrency cap and a separate circuit breaker per upstream. Count timeouts and upstream faults, excluding user errors. A demo breaker opens after five consecutive failures for ten seconds, then admits one probe. On success reset it. On failure reopen it.
5. For ordinary HTTP, start with a three-second gateway budget and shorter nested dependency deadlines. Retry an eligible GET at most once with jitter within that budget, only before sending a response. Do not automatically replay mutations. Clients resolve uncertain writes using the original idempotency key and a status read.
6. Treat SSE separately. Limit handshake time and active connections, disable buffering, flush events promptly and send a heartbeat every 15 seconds. Configure the edge idle timeout above the heartbeat interval. Close streams at token expiry, drain on shutdown and allow a fresh authenticated reconnect with Last-Event-ID. A slow reader gets a bounded buffer and disconnects if it falls behind.

**Illustrative token buckets per gateway replica**

| Request group | Key | Sustained refill | Burst |
|---|---|---:|---:|
| Login and registration | Trusted client IP | 5 per minute | 5 |
| Public reads | Trusted client IP | 60 per minute | 10 |
| Checkout | Customer ID | 6 per minute | 2 |
| Driver and kitchen commands | User ID and route group | 30 per minute | 5 |
| SSE connection attempts | Recipient ID | 6 per minute | 3 |

Limit active streams separately to two per recipient per replica. Bound the number of limiter entries and evict idle entries. Expose active streams, upstream timeouts, 429 counts and breaker transitions through structured logs or counters. Avoid per-customer metric labels.

Use a concurrency-safe limiter registry with bounded eviction. An in-memory bucket belongs to one gateway process. Reconnecting on another replica can use a separate allowance. Use separate upstream pools for long-lived streams where needed. A client disconnect or authorization error does not count toward the upstream breaker. Observe the 429 rate, upstream duration, active streams and breaker transitions without raw user identifiers.

### 5.2 Order Service

**Database** `mealflow_order`

| Record | Essential columns and purpose |
|---|---|
| orders | id, customer_id, restaurant_id, status, version, created_at, expires_at, correlation_id, current_quote_id, payment_attempt_id, ticket_id, delivery_id, assignment_id and latest domain statuses |
| draft_items and draft_delivery | Editable item, quantity, note, destination and method. Customer identity and totals remain server-controlled. |
| order_quotes | quote ID, order ID, customer ID, draft version, menu terms, route terms, fee, total, currency, valid_until and terms fingerprint |
| order_snapshots and order_items | Immutable restaurant, destination, delivery instructions, item names, options, unit prices, quantities and route terms |
| order_history and pickup_grants | Ordered status and progress changes with cause and version. A distinct grant identifies the assignment. |
| command_results, processed_events, pending_events, outbox_events, event_archive | Replayable responses, durable consumption, outbound facts and diagnostic records |

#### Draft, quote and checkout

POST /orders creates DRAFT version 1. Capture one database timestamp and derive expires_at from it. Neither editing nor requesting a quote extends this time. Validate each supplied line against one restaurant at quote time. Require positive quantities, checked integer arithmetic in minor units, one currency and a supported destination. Only server quotes supply prices. Quote validity ends at the earlier of the source validity limit and the draft deadline.

Order reads Restaurant terms first and passes the authoritative pickup ID plus destination ID to Delivery. Persist terms only after reacquiring the draft lock and verifying ownership, version and time. A re-quote changes the current quote reference without changing the editable item version. A stale reference fails even for the same draft version.

1. For a retried checkout, check the saved result for the authenticated customer, operation, key and fingerprint first. Return a committed success even if the original deadline has now passed.
2. Reject obviously expired drafts before quoting. Revalidate quotes, then lock the order row and check the version, state and database wall clock again. A request that waited for a lock may have crossed the deadline. Check the idempotency record again after waiting. Bind quote validity to the earlier of the quote and draft deadlines.
3. For an eligible checkout, use a conditional update and require one returned row. Insert the frozen snapshot, history, saved response and outbox in the same transaction. The successful guarded transition decides the race. If the operation rolls back, the draft remains subject to expiry.
4. For an expired draft, commit EXPIRED and its history and outbox once, then return HTTP 410 with DRAFT_EXPIRED. Never reject a committed checkout as expired. Use 409 for conflicting versions or a stale quote on a live draft.
5. Apply the same deadline to edits and new quotes. A background worker processes due drafts in small batches with FOR UPDATE SKIP LOCKED. It may run late without extending validity. Keep expired records for history. A customer may start a fresh draft and obtain a new quote.

Illustrative checkout guard inside the transaction, after locking by ID and customer and validating the stored quote.

```sql
UPDATE orders
SET status = 'PAYMENT_PENDING',
    version = version + 1
WHERE id = $1 AND customer_id = $2
  AND status = 'DRAFT' AND version = $3
  AND expires_at > clock_timestamp()
RETURNING id, version;
```

A zero-row result requires classification before returning. Do not write a payment request for that attempt. Index due drafts on expires_at and id with a partial predicate for DRAFT.

Revalidate all price, availability, currency and route terms before the final lock. No upstream call occurs while holding it. On a changed price return 409 QUOTE_CHANGED and require a new confirmation. On dependency failure return 503 without changing the deadline. The quote captures current terms without reserving inventory. The kitchen can reject the order later.

#### Authorization and cancellation

Lock the order by its primary key for cancellation, simulator outcomes and subsequent workflow facts. Verify attempt ID, expected amount, currency and state before accepting a result. A mismatch goes to diagnostics. A cancelled order never reopens. If authorization commits first, subsequent customer cancellation returns 409. Store the ticket ID on the first matching restaurant decision. Bind the first valid delivery result to the delivery request via order ID and causation. Subsequent results must match that delivery ID. Each accepted visible fact increments the Order version and produces one progress snapshot, even if the top-level status remains CONFIRMED.

```mermaid
flowchart TD
  A["Draft"] -->|Deadline| B["Expired"]
  A -->|Valid checkout| C["Payment pending"]
  A -->|Cancel| D["Cancelled"]
  C -->|"Cancellation wins"| D
  C -->|Decline| E["Payment failed"]
  C -->|"Approval wins"| F["Restaurant pending"]
  F -->|Reject| G["Restaurant rejected"]
  F -->|Accept| H["Confirmed and request delivery"]
```

#### Join and replay

For every applied kitchen or delivery fact, Order locks the order row, updates the corresponding projection and recomputes the following condition in the same transaction.

```text
order.status == CONFIRMED
AND kitchen.status == READY
AND delivery.status == DRIVER_ASSIGNED
AND currentAssignmentId is present
```

When true, advance to READY_FOR_PICKUP and emit order.pickup-authorized once for that assignment. Delivery stores the authorization only for the matching active assignment. Pickup checks the authenticated driver, current assignment ID, authorization, delivery state and absence of cancellation under lock. An early request returns 409 without side effects. An authorization for a previous assignment is ineffective.

A fresh delivery failure before pickup prevents further grants. A stale kitchen update after a terminal decision remains in the archive. Keep applying the recovery acknowledgment for a requested kitchen cancellation without reopening the order. The exact predecessor rules are in section 6.

### 5.3 Payment Service

**Database** `mealflow_payment` with payments, payment_attempts, processed_events and outbox_events.

1. Consume only order.payment-requested. Use the stable attemptId and orderId. Insert a unique payment row or lock the existing row. Claim the event receipt within this transaction.
2. Use a deterministic test fixture to choose AUTHORIZED or FAILED. A delayed result can be simulated by pausing the consumer or publisher. Store amount, currency, attempt, decision and outcome event atomically. No external provider is called.
3. For the same business attempt with another event ID, compare the frozen terms. Preserve the existing result and its event ID. Quarantine conflicting terms. A lost outcome can be republished from the saved outbox bytes.
4. An Order reconciliation worker reads the decision internally after a configured wait. Reapply a stored decision via the same event handler and identity. If missing, reissue the original request with the same event and attempt IDs. If unavailable, retry with bounded backoff and escalate while PAYMENT_PENDING. Stop reconciliation after an order terminal decision.

```mermaid
flowchart TD
    A["Consume payment request"] --> B{"Stored decision?"}
    B -->|Yes| C["Compare original terms"]
    C -->|Same| D["Return saved outcome"]
    C -->|Different| E["Quarantine mismatch"]
    B -->|No| F["Run simulated check"]
    F --> G["Commit decision and outbox"]
```

### 5.4 Restaurant Service

**Database.** mealflow_restaurant

**Main tables.** restaurants, restaurant_opening_hours, menus, food_items, food_categories, restaurant_orders, restaurant_order_items, outbox_events, processed_events

`PENDING → ACCEPTED → PREPARING → READY`\
A ticket can also end in REJECTED or CANCELLED.

#### Menu ownership and kitchen commands

**Manage menu and profile.** Public reads and checkout quotes use a single query without a locking clause. For owner edits, scope the write to the authenticated owner and restaurant. Include an expected version on updates and archival, increment it on success and append the catalog event in the same transaction. Concurrent edits to the same version yield one success and one conflict. Archive an item by marking it unavailable and retaining historical order snapshots.

**Menu creation.** Let the owner supply a stable food-item UUID when creating an item. A unique constraint prevents a retry from inserting another item. An identical create returns the existing result. A conflicting payload returns 409. Later edits and archives use the item version and the same owner scope.

Restaurant returns pickupId and menu version with the quote. Compare all item IDs against the same restaurant in one consistent read. Store hours with a restaurant time zone and use the local weekday and time at validation. A closed kitchen or unavailable item fails the entire quote.

Create a unique ticket only on order.restaurant-requested. Store item snapshots, notes, owner recipient and deadline in the same transaction as restaurant.ticket-created and the inbox receipt. The two-minute demo clock starts at intake. Lock the owner-scoped ticket before reading database wall time. At or after the deadline, a still-pending ticket becomes REJECTED with TIMEOUT. Both commands and the worker enforce this guard. A replay of an already committed action returns its stored result.

| Command | Required state | Result and fact |
|---|---|---|
| accept | PENDING before deadline | ACCEPTED and restaurant.order-accepted |
| reject or expire | PENDING | REJECTED and restaurant.order-rejected |
| start-preparation | ACCEPTED | PREPARING and restaurant.preparation-started |
| ready | PREPARING | READY and restaurant.food-ready |
| Internal kitchen cancellation | ACCEPTED, PREPARING or READY | CANCELLED and restaurant.ticket-cancelled. Preserve previous state and mark prepared food as loss if applicable. |

```mermaid
flowchart TD
    A["Pending ticket"] -->|Accept| B["Accepted"]
    A -->|"Reject or timeout"| C["Rejected"]
    B --> D["Preparing"]
    D --> E["Ready"]
    B -->|Stop| F["Cancelled"]
    D -->|Stop| F
    E -->|"Record prepared loss"| F
```

### 5.5 Delivery Service

**Database** `mealflow_delivery` with drivers, driver_availability, deliveries, delivery_offers, assignments, pickup_permissions, delivery_status_history, review_entries, processed_events, command_results and outbox_events.

The local delivery path is `WAITING_FOR_DRIVER → DRIVER_ASSIGNED → PICKED_UP → DELIVERING → DELIVERED`. Record FAILED or CANCELLED as terminal exceptions. A PENDING offer may end in ACCEPTED, DECLINED, EXPIRED or REVOKED. Driver availability moves from OFFLINE to AVAILABLE, OFFERED and BUSY. Decline or expiry returns the reservation to AVAILABLE unless the driver went offline.

Use a versioned fixture file inside Delivery. Restaurant supplies a seeded pickup location ID. Customers choose a synthetic destination ID and drivers have a seeded current zone. The client cannot supply a fee or override the restaurant location. Order requests a quote from its internal Delivery service. Delivery makes no outbound location calls.

| Location ID | Zone | Role |
|---|---|---|
| REST_01 | A | Restaurant pickup |
| HOME_01 | A | Same-zone destination |
| HOME_02 | B | Adjacent-zone destination |
| HOME_03 | C | Destination outside coverage from A |

| Pickup → destination | Simulated distance | Fee in cents | Demo travel time |
|---|---:|---:|---:|
| A → A | 1 km | 250 | 8 minutes |
| A → B | 3 km | 450 | 15 minutes |
| A → C | Unsupported | No quote | No estimate |

The table is a directed lookup. Missing routes are unsupported. Unknown location IDs return 422 INVALID_LOCATION. Known but unsupported routes return 422 OUTSIDE_DELIVERY_ZONE. Missing or corrupt configuration fails readiness and produces 503 when no replica is available. Never fall back to a zero fee.

Return the route version, fee, currency and estimated minutes. Save them in the accepted order snapshot. A fixture price change requires a new quote before checkout. After checkout, fixture changes cannot alter the accepted price. Match available drivers in the pickup zone by available_since then driver ID. For example, an available A driver is eligible for A → B. A B driver is excluded under this simplified policy. Estimated travel time is display data and does not trigger pickup or completion. The driver reports both via REST.

#### Reservation, acceptance and expiry

- Create one delivery per order on order.delivery-requested. Match AVAILABLE drivers by zone, earliest available time and driver ID. Skip locked candidates and avoid drivers who declined in the current round. With no candidate, schedule a retry with backoff.
- Lock delivery, driver availability and then offer consistently where applicable. Reserve a driver and insert a PENDING offer in one transaction. Enforce at most one pending offer per driver and per delivery with partial unique indexes. Commit before notifying the driver. Hold no transaction while awaiting a response.
- Give each offer 30 seconds, capped by the overall dispatch deadline. Accept only if the offer is current, addressed to the caller, PENDING, within both deadlines and paired with the reserved driver. Read database wall-clock time after acquiring locks. Change offer to ACCEPTED, driver to BUSY and delivery to DRIVER_ASSIGNED atomically with history and outbox. Enforce one active delivery per driver.
- On decline or expiry, release only the matching reservation. A database-backed worker recovers due offers after restart. If accept races expiry, exactly one transition wins. A late accept cannot displace another driver.
- For the demo, the dispatch deadline is five minutes from delivery creation. Expiry while still waiting revokes pending offers and emits delivery.failed with NO_DRIVER. Serialize deadline and accept on the same delivery. Once assigned, this timeout no longer applies.
- On pickup, start, completion or failure, guard the legal predecessor. Release the driver on completion or failure. A driver reporting failure after accepting uses the failure path. The baseline does not reassign after acceptance.

A worker selects a due delivery under lock. For a new reservation use the following candidate lookup. A round records the attempted drivers. When the pool is exhausted wait with backoff and start a fresh round within the same dispatch deadline.

```sql
SELECT a.driver_id
FROM driver_availability AS a
WHERE a.zone_id = $1 AND a.status = 'AVAILABLE'
  AND NOT EXISTS (
    SELECT 1 FROM delivery_offers AS o
    WHERE o.delivery_id = $2 AND o.round_no = $3
      AND o.driver_id = a.driver_id
  )
ORDER BY a.available_since, a.driver_id
LIMIT 1 FOR UPDATE OF a SKIP LOCKED;
```

Set availability to OFFERED, set current_offer_id and store the matching reservation. Use expires_at = LEAST(reserved_at + interval '30 seconds', dispatch_deadline). Driver requests resolve identifiers first, then lock delivery → driver → offer and recheck all links. Going offline while OFFERED uses the same order and revokes the reservation. BUSY cannot go offline. On accept create an assignment ID, set BUSY and emit delivery.driver-assigned. A late or revoked accept returns 409. Committed replays use command_results. Check the deadline when accepting even if the worker has stopped.

```mermaid
flowchart TD
  A["Waiting for driver"] --> B{"Search deadline passed?"}
  B -->|Yes| C["Release reservation and fail"]
  B -->|No| D["Reserve eligible driver"]
  D -->|Decline or expire| A
  D -->|Accept| E["Assigned"]
  E -->|"Valid pickup grant"| F["Picked up"]
  F --> G["Delivering"]
  G --> H["Delivered and driver released"]
```

Persist a grant for the matching active assignment before pickup. Check the authenticated driver, current assignment and delivery state under the delivery lock. A command without a valid grant returns 409. On failure invalidate the grant and release the driver with the history and outbox write. Before pickup send the failure stage to Order for kitchen cancellation. After pickup create a review record. A stalled assignment raises an alert only. The driver reports confirmed failure through the command API.

### 5.6 Notification Service

**Database.** mealflow_notification

**Main tables.** notifications, notification_deliveries, simulated_send_receipts (unique delivery ID), outbox_events, processed_events

#### Idempotent notification delivery

**Create notifications.** In one transaction, claim the source event and create each recipient’s notification and delivery job. Enforce UNIQUE(source_event_id, recipient_id, channel). Write notification.created through the outbox. Filter by source event type so notification outcome events cannot recursively create notifications.

**Send and retry.** Workers claim pending delivery jobs with FOR UPDATE SKIP LOCKED and commit a time-limited lease. Perform simulated sending after the transaction. Finalize only with the current lease token and write the result event atomically. Use a stable delivery ID in the simulated sender’s receipt store so a crash after sending can safely replay. Exhausted retries produce a terminal failure event.

**Read status.** List notifications by authenticated recipient. Mark read with a recipient-scoped conditional UPDATE that sets read_at once. Repeating the request preserves the first timestamp.

#### Durable SSE delivery

Consume only order.progress-updated for the customer, restaurant.ticket-created for the owner and delivery.offer-created for the addressed driver. Resolve recipients from the respective facts. Treat offers as advisory, since Delivery may have already expired them. Allocate a stream cursor by locking a per-recipient counter and incrementing it in the message transaction. This prevents a later cursor becoming visible before an earlier commit.

GET /notifications/stream accepts a bearer token and optional Last-Event-ID. Return text/event-stream, flush after each event and send a comment heartbeat every 15 seconds. Use a client capable of authenticated streaming. Query the durable inbox for the subject in cursor order after the last delivered ID. Periodic bounded reads on the same cursor cover both catch-up and live traffic, including writes on other replicas. An optional wakeup is only a hint.

```text
id: 105
event: order.progress-updated
data: {"orderId":"ord-42","orderVersion":8,"status":"CONFIRMED","kitchenStatus":"PREPARING","deliveryStatus":"DRIVER_ASSIGNED"}

```

On first connection or expired retention, provide a recipient high-water cursor and a resync indication. The client reloads its REST snapshot and resumes after that cursor, applying only newer versions. Reject invalid cursor syntax. Never access a different user's stream. Bound queues, terminate slow connections and stop streams at token expiry. Transport may redeliver. The client deduplicates cursors and order versions.

```mermaid
flowchart TD
  A["Recipient event"] --> B["Save notification and cursor"]
  B --> C["Replay or stream durable inbox"]
  B --> D["Claim simulated send job"]
  D --> E{"Receipt exists?"}
  E -->|Yes| F["Finalize with lease"]
  E -->|No| G["Send with stable ID"]
  G --> F
```

### 5.7 User Service

**Database.** mealflow_user.

**Main tables.** users, account_invitations, and outbox_events.

#### Registration and login

**Register.** Hash the password before acquiring database locks. Enforce a unique normalized login email. For invited users, claim the invitation with a conditional UPDATE WHERE consumed_at IS NULL AND expires_at > now() RETURNING role, reserved_user_id. Insert the user, consume the invitation and enqueue user.registered in a single transaction. A duplicate email rolls back the invitation claim. Public sign-up assigns CUSTOMER.

**Login.** Read one account by normalized email, verify the hash and issue a short-lived JWT. The login path needs neither an explicit row lock nor an open transaction during password verification. Return the same authentication failure for unknown accounts and incorrect passwords.

**Acceptance test.** Race registrations with the same invitation and different emails. One user and one registration event commit. A failed duplicate-email registration leaves a previously unused invitation available.

```mermaid
flowchart TD
  A["Register"]
  B{"Has invitation?"}
  C["Claim reserved role"]
  D["Assign customer role"]
  E["Insert user and outbox"]
  F["Commit or roll back"]
  A --> B
  B -->|yes| C
  B -->|no| D
  C --> E
  D --> E
  E --> F
```

### 5.8 Search Service

**PostgreSQL database.** mealflow_search

**PostgreSQL tables.** processed_events, indexing_jobs, indexing_failures, reindex_runs, restaurant and food projection rows with source versions and a per-food index version

**Elasticsearch index.** mealflow-foods-v1

#### Indexing, reads and recovery

**Search and ranking.** Query Elasticsearch without a PostgreSQL transaction. Deliver exact, full-text, fuzzy and filtered search first. Treat autocomplete, hybrid ranking and embeddings as extensions after the baseline works. Checkout revalidates the catalog in Restaurant Service because search results can lag.

**Apply catalog events.** Add a source aggregate version to catalog events, distinct from the event schema version. Store the latest restaurant and item snapshots in mealflow_search. In one transaction claim the event, apply only a newer version and enqueue affected item jobs. Give each resulting food document a monotonically increasing local projection version, including restaurant changes and archives. Deduplicate order.delivered before incrementing popularity.

**Index and rebuild.** Claim jobs with a lease and call Elasticsearch after commit. Use the projection version to prevent a delayed write from overwriting a newer document. Keep an archived document as a versioned tombstone excluded from searches. To rebuild, backfill a new index from the durable projection, catch up concurrent changes, verify counts and sample queries, then switch the read alias.

**Acceptance test.** Process item versions 3, 5 (archive), then 4. Replay the indexing jobs out of order. The item stays hidden. Stop Elasticsearch during an update and verify the pending job completes after restart.

```mermaid
flowchart TD
  A["Claim domain event"]
  B{"Newer source version?"}
  C["Ignore stale update"]
  D["Update projection and queue job"]
  E["Index by version"]
  F["Retry on outage"]
  A --> B
  B -->|no| C
  B -->|yes| D
  D --> E
  E -->|failed| F
  F --> E
```

## 6. Order transition matrix

Every change below is a local Order transaction. Besides the named workflow output, persist history and the customer-visible progress snapshot. No-op replays never append another progress event.

| Trigger | Required order state | Result and outbound decision |
|---|---|---|
| Create | New | DRAFT with fixed expiry |
| Guard or expiry worker | DRAFT at or beyond deadline | EXPIRED and order.draft-expired |
| Customer cancellation | Live DRAFT or PAYMENT_PENDING | CANCELLED and order.cancelled |
| Valid checkout | Live DRAFT | PAYMENT_PENDING and order.payment-requested |
| payment.failed | PAYMENT_PENDING | PAYMENT_FAILED |
| payment.authorized | PAYMENT_PENDING | RESTAURANT_PENDING and order.restaurant-requested |
| restaurant.order-rejected | RESTAURANT_PENDING | RESTAURANT_REJECTED |
| restaurant.order-accepted | RESTAURANT_PENDING | CONFIRMED, ticket ACCEPTED and order.delivery-requested |
| restaurant.preparation-started | CONFIRMED with accepted ticket | Kitchen PREPARING. Preserve delivery projection. |
| restaurant.food-ready | CONFIRMED with preparing ticket | Kitchen READY. Evaluate both facts. |
| delivery.driver-assigned | CONFIRMED with matching delivery request | Store active assignment. Evaluate both facts. |
| Both facts present | CONFIRMED within the transaction receiving the second fact | READY_FOR_PICKUP and order.pickup-authorized for that assignment |
| delivery.order-picked-up | READY_FOR_PICKUP | PICKED_UP |
| delivery.started | PICKED_UP | DELIVERING |
| delivery.completed | DELIVERING | DELIVERED and order.delivered |
| delivery.failed before pickup | CONFIRMED or READY_FOR_PICKUP | DELIVERY_FAILED and order.kitchen-cancellation-requested |
| delivery.failed after pickup | PICKED_UP or DELIVERING | DELIVERY_FAILED with review reference |
| restaurant.ticket-cancelled | DELIVERY_FAILED with outstanding cancellation | Record acknowledgment while retaining the terminal order state |

Check correlation and identifiers against the frozen order, ticket, delivery and assignment. Defer a valid fact missing its predecessor. For example, delivery.started waits for pickup. Replay duplicate terminal facts as no-ops. Capture contradictory outcomes for diagnosis.

### Diagnostic reads and archive

Use indexed internal queries over order ID and correlation ID for diagnosis. Store complete raw bytes separately from extracted columns. Record occurredAt at the producer, recordedAt at archive insertion, causation ID, topic, partition and offset. A timeline may sort by occurredAt with coordinates as a tie-breaker. Follow causation to establish dependencies across services. Full replay into a live processor must preserve event IDs and deduplication semantics.

The archive group persists original key, value and headers with topic, partition, offset and decode flags. Separate raw observations keyed by coordinates from the logical event index keyed by valid event ID. A republished ID at another offset has a second observation and one logical event. A retry of the same coordinate inserts nothing. Alert on inconsistent bytes for a repeated ID. Malformed records remain visible without an extracted ID.

## 7. Database constraints and query review

Keep foreign keys within each database. Treat external IDs as contract references. Index the following guards in their owning migrations.

| Store | Constraint or index | Purpose |
|---|---|---|
| User | UNIQUE(normalized_email), UNIQUE(invite_hash), unique reserved identity | One invitation claim |
| Command handlers | UNIQUE(actor_id, operation, idempotency_key) plus saved fingerprint and response | Safe replay even across gateway replicas |
| Order | UNIQUE(order_id,version) on history, UNIQUE(order_id) on snapshot, UNIQUE(order_id,assignment_id) on grants | One snapshot and one grant for the active assignment |
| Order | Partial (expires_at,id) for DRAFT, (customer_id,created_at,id) for list reads | Due worker and customer pagination |
| Archive | UNIQUE(topic,partition,offset) on observations, UNIQUE(event_id) on logical events | Preserve occurrences and deduplicate logical records |
| Payment | UNIQUE(order_id), UNIQUE(attempt_id) | One simulated decision |
| Restaurant | UNIQUE(order_id) on ticket, (restaurant_id,status,id) queue, partial due-ticket index | Intake and timeout races |
| Delivery | UNIQUE(order_id), (zone_id,available_since,driver_id) for available drivers, index on next_attempt_at for waiting jobs | Single delivery and bounded worker scans |
| Delivery offers | Partial unique driver and delivery indexes while pending, expiry index, (delivery_id,round_no,driver_id) | No double reservation and efficient deadline processing |
| Notification | UNIQUE(source_event_id,recipient_id,channel), UNIQUE(recipient_id,cursor), UNIQUE(delivery_id) on send receipts | Cursor replay and send deduplication |
| Search | Stable source ID and source version per restaurant/item. Unique (food_id,projection_version) for jobs | A stale projection or index write cannot overwrite newer content |
| All producers/consumers | Stable outbox event ID and aggregate version/ordinal. Receipt UNIQUE(consumer_name,event_id) | Publish after commit and apply a redelivered input once per logical consumer |

```sql
CREATE UNIQUE INDEX one_pending_offer_per_driver
ON delivery_offers (driver_id) WHERE status = 'PENDING';

CREATE UNIQUE INDEX one_pending_offer_per_delivery
ON delivery_offers (delivery_id) WHERE status = 'PENDING';

CREATE UNIQUE INDEX one_active_delivery_per_driver
ON deliveries (driver_id)
WHERE status IN ('DRIVER_ASSIGNED', 'PICKED_UP', 'DELIVERING');
```

**Review checklist for a migration.** Identify the invariant protected by each constraint, the command that can race and the error mapping the caller sees. Exercise two concurrent sessions against PostgreSQL. For worker queries inspect the plan against seeded data. Release leases after work or let them expire after a crash. Retain tombstones and deduplication records long enough to cover the agreed replay window.

## 8. Engineering and release checks

Apply gofmt, go vet and module-level tests. Use table-driven tests for transitions and separate connections plus a barrier for race tests. Use PostgreSQL, Kafka or Elasticsearch containers when verifying those adapters. Check query error mapping, cancellation, recovery, idempotency, SQL migrations and generated sqlc files. Avoid mutable global state. Close connections, cancel contexts, stop long-running workers and drain HTTP on shutdown. Capture a successful flow, a cancellation race, a duplicate, a restart and an archive query as thesis evidence.

Exercise actual transactions against PostgreSQL. Make timing deterministic with injected application clocks and explicit database barriers. Run TTL-01 through TTL-02, LOC-01 through LOC-02, GW-01 through GW-04 and SSE-01 from the lifecycle. The implementation spec assigns each check to a delivery step.

## Historical source

The [original MealFlow design](https://docs.google.com/document/d/1H-ZmXWxpvgcUur1vD5Eo0q_3P6CGwHuE-QxbCeLgT4Y) records the earlier design. Use the linked lifecycle v2 for current business rules.
