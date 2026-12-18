# MealFlow | Order lifecycle v2

**Revised design addendum · 18 December 2026**

This document defines the business rules and failure policies used by the revised [high-level design](01-mealflow-high-level-design.md), [low-level design](02-mealflow-low-level-design.md) and [implementation spec](03-mealflow-implementation-spec.md). The demo covers one restaurant per order, home delivery, one active delivery per driver and live progress updates.

| Decision | Consequence |
|---|---|
| An unsubmitted draft expires five minutes after creation | Editing, quoting and retrying do not extend the deadline. Committed checkouts are exempt. |
| Payment is a simulated approval check | No funds move. No holds, capture, settlement or refunds are implemented. An approval records the historical decision even if fulfilment later fails. |
| Delivery uses fixed synthetic locations | Quotes and driver selection work offline without GPS, geocoding or a routing provider. |
| Gateway handles the HTTP boundary | Use a reverse proxy, rate limits and connection limits. Delegate replica selection to cluster networking. |
| Keep strongly related operations together | Go packages separate responsibilities inside a service. Each stateful service owns its database and transactions. |

The five-minute draft rule is a requirement. Other fee, duration and traffic settings below are proposed demo parameters. Test them before treating them as capacity targets.

## 1. Decisions and ownership

| Deployable | Owns | Internal modules or boundary |
|---|---|---|
| Gateway | HTTP routing and traffic control | Verify the signed JWT including issuer, audience and expiry. Strip untrusted identity headers. Pass authenticated identity over a trusted internal channel. |
| User | Account, credentials, roles and invitations | Public registration creates CUSTOMER. One-time invitations link an owner or driver to a seeded profile. |
| Order | What the customer ordered, agreed total and overall progress | Draft, quote assembly, checkout, workflow state machine and history share one database. Separate the archive consumer from workflow processing. |
| Restaurant | What the restaurant can sell and prepare | Catalog provides menu, ownership checks and authoritative quotes. Kitchen owns tickets, acceptance and preparation. |
| Payment | Simulated payment decision | Approve or decline once per order and record the result. Only Payment writes payment records. |
| Delivery | How an order reaches the customer | Fee quote, driver availability, matching, timed offers, assignment and delivery progress. |
| Notification | Recipient-specific messages and live updates | Persist inbox entries, stream through SSE and retry simulated sends independently. |
| Search | Menu discovery | Index catalog changes. Checkout always checks the authoritative catalog. |

## 2. Checkout and restaurant handoff

1. The authenticated customer creates an editable order with a stable order ID. Save item IDs, positive quantities, optional kitchen notes, synthetic destination ID, delivery instructions and method. Allow incomplete drafts. Do not start a payment on draft creation. Set expires_at to created_at plus five minutes using one database timestamp.
2. On quote, Order requests one menu snapshot from Restaurant and a zone-based fee from Delivery. Check opening hours, item availability, zone coverage and currency. Store a short-lived quote bound to the draft version and customer. Display the item subtotal, fee and total in integer minor units. A menu quote does not reserve stock.
3. At checkout, require the accepted quote ID, expected draft version and a customer-scoped idempotency key. Look up a prior result first. Revalidate upstream terms outside the write transaction. On a changed price, require fresh confirmation. On dependency failure, keep the original deadline and start no payment.
4. In one Order transaction lock the draft, recheck ownership, version, expiry and state, freeze the snapshot, set PAYMENT_PENDING and append history, saved response and outbox. Only one checkout may win even with two different keys. Same key and same request returns the saved result. Changed request with the same key returns 409.
5. Payment consumes order.payment-requested once per order and reports its outcome. Order verifies the order ID, amount, currency and expected state. On a matching authorization while PAYMENT_PENDING, record the payment outcome and transition to RESTAURANT_PENDING. Emit order.restaurant-requested once. No food preparation is implied.
6. Restaurant opens one ticket per order. An owner may accept or reject a pending ticket. Acceptance starts two independent paths. Order sets CONFIRMED and requests delivery. Kitchen may start preparing and mark food ready. A rejected ticket ends the order as RESTAURANT_REJECTED and never starts dispatch.

### 2.1. Hard expiry at five minutes

An order created at 12:00:00 expires at 12:05:00. An edit at 12:04:59 keeps this deadline. At equality the draft has expired. Use a UTC timestamp with time zone. Return expiresAt in the draft response so clients can display a countdown.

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

### 2.2. Simulated locations and fees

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

### 2.3. Minimum data by recipient

| Message | Data allowed for the use case |
|---|---|
| order.payment-requested | Order and payment attempt IDs, amount in minor units and currency |
| order.restaurant-requested | Order and restaurant IDs, item and option snapshots, quantities and kitchen notes |
| order.delivery-requested | Order ID, synthetic pickup ID, pickup and destination zones and an opaque reference to the delivery details |
| delivery.offer-created | Offer ID, driver recipient ID, order reference, pickup area, destination zone and expiry |
| order.progress-updated | Customer recipient ID, order ID, order version, safe progress fields and reason code |

Delivery resolves the delivery reference through an authenticated internal Order read. This read only retrieves stored details. It performs no location lookup. Only the assigned driver can read the synthetic destination and delivery instructions through Delivery. Omit customer addresses from kitchen tickets, offers and timeline events. Use synthetic notes for the demo because the archive retains published event bytes. Do not publish credentials or payment tokens.

## 3. Concurrent work and pickup

```mermaid
flowchart TD
    A["Restaurant accepts"] --> B["Kitchen prepares food"]
    A --> C["Delivery searches for a driver"]
    C --> D["Offer pending"]
    D -->|Decline or expire| C
    D -->|Accept| E["Driver assigned"]
    B --> F["Food ready"]
    F --> G{"Order has both facts?"}
    E --> G
    G -->|No| H["Wait for the other fact"]
    H -->|Next fact| G
    G -->|Yes| I["Order permits pickup"]
    I --> J["Assigned driver picks up"]
    J --> K["Delivering"]
    K --> L["Delivered"]
```

Order maintains an overall status and local copies of the latest accepted domain facts. Restaurant, Delivery and Payment remain authoritative for their local states.

| Field | Normal path | Other outcomes |
|---|---|---|
| Order status | DRAFT → PAYMENT_PENDING → RESTAURANT_PENDING → CONFIRMED → READY_FOR_PICKUP → PICKED_UP → DELIVERING → DELIVERED | EXPIRED, CANCELLED, PAYMENT_FAILED, RESTAURANT_REJECTED, DELIVERY_FAILED |
| Kitchen ticket | PENDING → ACCEPTED → PREPARING → READY | REJECTED, CANCELLED |
| Delivery | WAITING_FOR_DRIVER → DRIVER_ASSIGNED → PICKED_UP → DELIVERING → DELIVERED | FAILED, CANCELLED |
| Offer | PENDING → ACCEPTED | DECLINED, EXPIRED, REVOKED |
| Driver availability | OFFLINE → AVAILABLE → OFFERED → BUSY → AVAILABLE | Decline or expiry releases the reservation. Going offline while offered revokes the offer atomically. |
| Simulated payment | PENDING → AUTHORIZED | FAILED. AUTHORIZED means that the simulator approved the request. It creates no financial obligation. |

**Meaning of READY_FOR_PICKUP in v2.** Both food and driver are ready for handoff in the system. Physical arrival is not tracked. A customer can already see food ready while the overall state remains CONFIRMED and dispatch is still searching.

For every applied kitchen or delivery fact, Order locks the order row, updates the corresponding projection and recomputes the following condition in the same transaction.

```text
order.status == CONFIRMED
AND kitchen.status == READY
AND delivery.status == DRIVER_ASSIGNED
AND currentAssignmentId is present
```

When true, advance to READY_FOR_PICKUP and emit order.pickup-authorized once for that assignment. Delivery stores the authorization only for the matching active assignment. Pickup checks the authenticated driver, current assignment ID, authorization, delivery state and absence of cancellation under lock. An early request returns 409 without side effects. An authorization for a previous assignment is ineffective.

## 4. HTTP surface through the gateway

| Actor | Proposed routes | Checks |
|---|---|---|
| Customer | POST /orders, PATCH /orders/{id}, POST /orders/{id}/quote, POST /orders/{id}/checkout | POST creates a draft in v2. Only the owner may mutate an editable draft. An edit invalidates its quote. Expired drafts return 410. |
| Customer | GET /orders/{id}, GET /orders/{id}/history, POST /orders/{id}/cancel | Scope by customer. Permit cancellation of a live draft or PAYMENT_PENDING. Apply expiry first for a draft. |
| Owner | GET /owner/restaurants, GET /owner/restaurants/{id}/orders | Restaurant resolves owned restaurants from authenticated subject. |
| Owner | POST, GET, PATCH and DELETE under /owner/restaurants/{id}/foods | Check ownership and expected version. Archive deleted products and retain order snapshots. |
| Owner | POST /owner/restaurants/{id}/orders/{orderId}/{action} | Whitelist accept, reject, start-preparation and ready. Validate ticket belongs to this restaurant and caller. |
| Driver | PUT /driver/availability, GET /driver/offers, POST /driver/offers/{offerId}/{action} | Only the addressed driver can accept or decline. Use server time. |
| Driver | GET /driver/delivery, POST /driver/deliveries/{id}/{action} | Whitelist pickup, start, complete and fail. Check the current driver at every step. |
| Recipient | GET /notifications, GET /notifications/stream | Require authenticated, recipient-scoped access. |

Use 401 for invalid authentication, 403 for denied roles, 404 for inaccessible resources where existence is private, and 409 for conflicting state. A repeat of the same successful command with its idempotency key returns its saved result.

### 4.1. Gateway and load balancing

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

**Gateway quota scope.** Per-replica in-memory limits require no additional datastore. Counters reset on restart and two replicas can admit roughly twice the configured sustained rate for a client that reaches both. Shared IPs may also affect unrelated users. If a strict global quota becomes a requirement, use a shared limiter or a coordinated edge policy and specify its outage behavior. Quotas never replace database constraints.

## 5. Dispatch and failure policy

- Create one delivery per order on order.delivery-requested. Match AVAILABLE drivers by zone, earliest available time and driver ID. Skip locked candidates and avoid drivers who declined in the current round. With no candidate, schedule a retry with backoff.
- Lock delivery, driver availability and then offer consistently where applicable. Reserve a driver and insert a PENDING offer in one transaction. Enforce at most one pending offer per driver and per delivery with partial unique indexes. Commit before notifying the driver. Hold no transaction while awaiting a response.
- Give each offer 30 seconds, capped by the overall dispatch deadline. Accept only if the offer is current, addressed to the caller, PENDING, within both deadlines and paired with the reserved driver. Read database wall-clock time after acquiring locks. Change offer to ACCEPTED, driver to BUSY and delivery to DRIVER_ASSIGNED atomically with history and outbox. Enforce one active delivery per driver.
- On decline or expiry, release only the matching reservation. A database-backed worker recovers due offers after restart. If accept races expiry, exactly one transition wins. A late accept cannot displace another driver.
- For the demo, the dispatch deadline is five minutes from delivery creation. Expiry while still waiting revokes pending offers and emits delivery.failed with NO_DRIVER. Serialize deadline and accept on the same delivery. Once assigned, this timeout no longer applies.
- On pickup, start, completion or failure, guard the legal predecessor. Release the driver on completion or failure. A driver reporting failure after accepting uses the failure path. The baseline does not reassign after acceptance.

### 5.1. Order and fulfilment failures

| Failure | Detection and recovery | Result to verify |
|---|---|---|
| Draft expires while checkout waits | Recheck the database clock after locking. The worker and handler share the guarded transition. | One order.draft-expired event, HTTP 410 and no payment request if expiry wins. |
| Two checkouts or lost response | Enforce customer-scoped unique keys and a single DRAFT transition. Replay the saved result for a matching request. | One immutable order and one payment request. A reused key with changed input returns 409. |
| Stale menu or location quote | Invalidate changes, re-quote and require explicit acceptance of new terms. A dependency outage preserves only the remaining draft lifetime. | 409 for changed terms, 422 for unsupported input or 503 for unavailable dependency. |
| Customer cancels during payment | Serialize cancellation and authorization on the Order row. Only a winning approval may open the kitchen ticket. An earlier cancellation ends the order. Record any later simulator result as ignored for workflow purposes. | CANCELLED with no kitchen ticket, or RESTAURANT_PENDING and a 409 cancellation response. |
| Simulator declines or does not respond | A decline ends checkout. For missing results, query Payment internally by order ID. Reissue the same request ID only if no decision exists. Escalate after bounded retries. | PAYMENT_FAILED on decline. While unknown, show PAYMENT_PENDING and never start the kitchen. |
| Restaurant rejects or never responds | Serialize owner response and the ticket expiry worker on one ticket. For the demo, reject a pending ticket two minutes after intake. | RESTAURANT_REJECTED with a reason and no delivery. |
| Driver declines, times out or goes offline during an offer | Lock the current reservation and revoke or close only that offer. Select the next eligible driver until the dispatch deadline. | No stale reservation. A late accept returns 409. |
| Multiple workers compete for one driver | Lock available candidates with SKIP LOCKED. Use unique indexes for pending reservations and active assignments. Retry a losing transaction with a fresh candidate. | One reservation or active delivery per driver. |
| No driver by the search deadline | Under the delivery lock, expire outstanding offers and publish delivery.failed once. Order requests kitchen cancellation. | DELIVERY_FAILED with NO_DRIVER. Record any prepared food as a simulated loss. |
| Food ready and driver assigned race | Apply each fact under the order lock. Recompute the pickup condition after each. Reject early pickup or an obsolete assignment. | Exactly one pickup authorization for the current assignment. |
| Stalled kitchen or assigned driver does not arrive | Raise an operator alert after a configurable target. Keep the assignment until failure is confirmed. An authenticated driver can report failure. The demo has no automatic reassignment after acceptance. | No duplicate assignment. An alert alone cannot authorize pickup or mark delivery complete. |
| Confirmed failure before pickup | Mark the delivery failed, revoke pickup permission and release the driver atomically. Order requests kitchen cancellation. Kitchen records any already prepared food. | DELIVERY_FAILED, no further pickup and no active reservation. |
| Confirmed failure after pickup | Close the delivery as failed, release the driver and create an operator review entry. Retrying the same report returns the saved result. | No second pickup and no automatic replacement. |
| Wrong owner or driver | Check authenticated subject, restaurant or assignment and state on each mutation. | 403 for denied role or 404 for inaccessible resource. No write or event. |

The five-minute dispatch timer starts when Delivery creates the delivery. It is independent of the draft timer. Kitchen cancellation only stops work that can still be stopped. Record the outcome if food is already ready. Manual review is a diagnostic record for the thesis operator, with no separate admin service.

### 5.2. Gateway, infrastructure and messaging failures

| Failure | Handling | Evidence |
|---|---|---|
| Rate exceeded | Return 429 with Retry-After based on time until a token is available. Reject before proxying. | Rejection count increases, upstream request count stays unchanged. |
| One replica fails | Readiness removes the endpoint from new traffic after propagation. Existing connections may break. Reconnect SSE using its cursor. | Healthy replicas continue serving new connections. |
| No ready upstream, circuit open or concurrency cap reached | Return 503 with a short retry hint when unavailability is known. Allow bounded health probes. | Other service routes remain usable. |
| Upstream connection reset or malformed response | Before headers, return 502. After a response begins, terminate the stream. Never synthesize a second response. | Logs identify upstream, request ID and error class. |
| Upstream deadline exceeded | Cancel the downstream request and return 504 before headers. Reconcile a timed-out write using the same key. | A retry cannot create a second order or assignment. |
| Database contention or outage | Roll back failed work. Retry only known rolled-back transient conflicts within budget. Reconcile an unknown commit outcome by idempotency key. | No partial state or uncommitted outbox event is published. |
| Kafka unavailable or publisher crashes | Keep committed outbox rows. Retry with bounded exponential backoff and jitter. Alert on age of oldest pending row. | Restart drains backlog. Repeated publication causes one business effect. |
| Replayed, out-of-order or invalid event | Deduplicate by event ID. Persist early events until prerequisites arrive. Quarantine invalid payloads or exhausted retries with reason and correlation ID. Replay through the same deduplication path after repair. | No state regression or blocked unrelated order. |
| Notification service offline or slow SSE reader | Persist recipient messages before streaming. Resume via cursor, or fetch state and start a fresh stream if retention has expired. | Order can complete during outage. No missing final status or cross-user replay. |
| Search index stale or unavailable | Revalidate items against Restaurant. Return a clear search error during outage and allow direct restaurant reads. Replay indexing jobs by source version. | No checkout based on an outdated search price. |

Simulated payment records have no monetary side effects. Restaurant rejection and delivery failure are order outcomes.

## 6. Events and live updates

Keep the existing six domain topics, keyed by order ID for order-related messages. Order publishes the workflow requests for checkout, kitchen intake, dispatch, pickup and kitchen cancellation. Only the service performing an action publishes its outcome. Notification publishes delivery diagnostics separately. A failed notification cannot block order progress.

| Producer | Messages | Consumer |
|---|---|---|
| Order | order.draft-expired, order.cancelled | Archive, with the customer-facing outcome sent via order.progress-updated |
| Order | order.payment-requested | Payment |
| Order | order.restaurant-requested, order.kitchen-cancellation-requested | Restaurant |
| Order | order.delivery-requested, order.pickup-authorized | Delivery |
| Payment | payment.authorized, payment.failed | Order |
| Restaurant | restaurant.order-accepted, restaurant.order-rejected, restaurant.preparation-started, restaurant.food-ready, restaurant.ticket-cancelled | Order |
| Delivery | delivery.driver-assigned, delivery.order-picked-up, delivery.started, delivery.completed, delivery.failed | Order |
| Order | order.progress-updated for each customer-visible change, including independent kitchen and driver updates | Notification |
| Delivery and Restaurant | delivery.offer-created and restaurant.ticket-created | Notification for the target driver or owner |
| Order | order.delivered once on completion | Search for the existing popularity projection |

Persist domain changes, history and outbox in one local transaction. Use unique event IDs for inbox deduplication, per-aggregate versions for ordering and a correlation ID per order. Acknowledge Kafka after committing the effect or durable pending work. Buffer missing prerequisites with bounded retries. Do not assume order across topics. Ignore stale transitions after terminal states while still retaining simulator results for audit.

Persist recipient notifications before SSE transmission. Use a monotonically increasing recipient cursor as the SSE ID. Resume with Last-Event-ID and replay only the caller's retained notifications. On a missing cursor or expired retention, load the current order by REST. Apply only newer order versions to the displayed snapshot. A driver can fetch active offers even if the notification is delayed.

## 7. Changes to implementation and acceptance tests

The implementation spec maps each rule to a change and a test. Use one checkout trigger, `order.payment-requested`, and one dispatch trigger, `order.delivery-requested`. The latter follows restaurant acceptance. The kitchen sends food readiness to Order. Only Order can authorize pickup.

| Spec steps | Scenario | Required evidence |
|---|---|---|
| R03, D00, O06–O07, O02 | Save draft, edit after quote, confirm stale quote, repeat checkout with two keys | No payment request on draft or stale quote. Exactly one successful snapshot and payment request. |
| O03–O04, P01–P02 | Race cancellation with authorization in both orders. Replay a late authorization. | Exactly one decision on kitchen handoff. No kitchen ticket when cancellation wins. |
| R04–R05 | Wrong owner attempts ready. Race acceptance against kitchen timeout. | Unauthorized operation does nothing. Only one ticket outcome commits. |
| D01–D02, D04 | Two workers offer two orders to one driver. Race accept with timeout and restart the worker. | At most one reservation and active delivery. No leaked reservation or late assignment. |
| D03, O05 | Deliver ready first, assignment first and both concurrently. Replay each fact. | Two distinct progress updates, one pickup authorization, no early or wrong-driver pickup. |
| D04, O05 | No driver until deadline. Replay dispatch failure. | No active offer, one failed order and one kitchen cancellation request. |
| N01, N03 | Disconnect SSE before completion, then reconnect and replay the same event. | One durable notification per recipient and event. No cross-user data and no status regression. |
| E01 | Customer checks out, owner accepts, driver A declines, B accepts, kitchen marks ready, B delivers. | Trace one correlation ID through all services. Final order DELIVERED, B AVAILABLE, customer timeline complete. |

### 7.1. Additional reproducible checks

| Test | Setup and action | Pass condition |
|---|---|---|
| TTL-01 | Fix the creation time. Edit at +299 s and check separate drafts at +299 s, +300 s and +301 s with a valid quote. Stop the expiry worker. | First checkout may succeed. The latter two return 410. Editing never moves expiresAt. |
| TTL-02 | Hold the draft lock across expiry, then release it to the waiting checkout and worker. Replay a separate successful checkout after expiry. | The waiting draft expires exactly once. The successful checkout replays its saved response. |
| LOC-01 | Disable external network access. Quote REST_01 to each seeded home and an unknown ID. | Fees are 250 and 450 cents. The third route and unknown ID return distinct 422 errors. |
| LOC-02 | Seed available drivers in A and B. Quote A → B, then update the fixture price before confirmation. | A is the pickup zone. A changed price requires confirmation. Previously checked-out orders retain their fee. |
| GW-01 | Use an isolated checkout bucket with a fixed clock. Send three immediate requests for one customer, then another customer request. | The third request gets 429 and Retry-After. The second customer has an independent bucket. |
| GW-02 | Route test traffic using new connections through two ready gateway replicas. Stop one and wait for endpoint removal. | Both initially receive traffic. The survivor handles new requests. Show the difference between local and global quotas. |
| GW-03 | Make one backend exceed five consecutive deadlines. Try another route, restore the backend and wait for a probe. | 504 during timeouts, 503 while open, unaffected route succeeds and one successful probe restores service. |
| GW-04 | Drop a checkout response after commit. Replay with the same key through another gateway. | Identical order ID and one payment request. |
| SSE-01 | Disconnect an authenticated stream during driver assignment. Reconnect through a different replica with the previous cursor. | Recipient sees the missed update and final status exactly once in the displayed timeline after deduplication. |

Use injected application clocks in unit tests. For PostgreSQL integration tests, seed timestamps relative to the database clock and use independent connections with a barrier. Record IDs, HTTP outcomes, state history, outbox counts and the relevant worker logs. These are proposed acceptance criteria. No runtime tests have been executed against an implementation.

## Design references

- [WHATWG HTML — Server-sent events](https://html.spec.whatwg.org/multipage/server-sent-events.html)
- [Kubernetes — Service and backend endpoints](https://kubernetes.io/docs/concepts/services-networking/service/)
- [Go — HTTP reverse proxy](https://pkg.go.dev/net/http/httputil#ReverseProxy)
- [Go — Token bucket rate limiter](https://pkg.go.dev/golang.org/x/time/rate)
- [PostgreSQL — Date and time functions](https://www.postgresql.org/docs/current/functions-datetime.html)
