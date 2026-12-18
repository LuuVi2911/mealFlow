# MealFlow high-level design

**Backend thesis design · 18 December 2026 · Lifecycle v2**

[Business lifecycle](04-mealflow-order-lifecycle-v2.md) · [Technical contracts](02-mealflow-low-level-design.md) · [Implementation plan](03-mealflow-implementation-spec.md)

## 1. Purpose and demonstration

MealFlow follows an editable food order from a five-minute draft to delivery. The thesis examines whether independent services can preserve one checkout, one assigned driver and one valid pickup when messages arrive twice, requests time out or workers restart.

In the main demonstration a customer confirms the same checkout twice. The owner accepts one ticket. While the kitchen works, driver A declines and driver B accepts. A customer stream shows both kitchen and driver updates. B can collect the food only after the kitchen reports it ready. A reviewer follows one correlation ID from the draft to the delivery record. A second run reverses the order of the two facts. Both runs must produce the same pickup decision.

## 2. Actors, trust and ownership

| Actor | Public actions | Enforced boundary |
|---|---|---|
| Visitor | Register, log in, search and read active menus | Public routes only |
| Customer | Create and edit drafts, quote, confirm, cancel and read own orders | Order checks the authenticated customer ID |
| Restaurant owner | List owned restaurants, maintain items and progress kitchen tickets | Restaurant verifies both ownership and ticket membership |
| Driver | Set availability, receive offers, accept or decline and progress a delivery | Delivery verifies the offer recipient and current assignment |
| All signed-in users | Read their own inbox and open a live stream | Notification scopes every cursor and read to the recipient |
| Thesis operator | Load fixtures, deploy and examine diagnostic records | Internal tooling with no public archive route |

Public registration assigns CUSTOMER. A single-use invitation reserves an owner or driver identity. User issues a short-lived signed JWT. Gateway verifies claims and route permissions. Each backend verifies the token and checks its own resource relationships.

## 3. Runtime architecture

```mermaid
flowchart TD
    C["Customer, owner and driver clients"] --> I["Ingress controller"]
    I --> G["Gateway replicas"]
    G --> U["User"]
    G --> O["Order"]
    G --> R["Restaurant"]
    G --> D["Delivery"]
    G --> N["Notification and SSE"]
    G --> S["Search"]
    O -->|"Menu quote"| R
    O -->|"Route quote"| D
    O <--> K["Kafka"]
    K <--> P["Payment"]
    R <--> K
    D <--> K
    U --> K
    K <--> N
    K --> S
    S --> E["Elasticsearch"]
```

The diagram shows primary HTTP calls and messaging. Internal reads for payment reconciliation and assigned delivery details use authenticated service routes. Each stateful component owns its PostgreSQL database and migrations. The eight deployments share a repository. The archive runs as an independent consumer inside Order.

| Component | Decisions and data it owns |
|---|---|
| Gateway | Fixed upstream routes, JWT policy, request limits, timeouts, breaker state and streaming transport. No durable business data. |
| User | Credentials, invitation claims, account roles and signing keys. |
| Restaurant | Profile, menu, opening hours, item quotes, ticket acceptance and kitchen readiness. |
| Order | Draft, quote assembly, frozen checkout, workflow decisions, status history and customer-facing progress. |
| Payment | One reproducible approval or decline per order. The simulator moves no funds. |
| Delivery | Synthetic route table, fees, driver availability, reservations, consent, assignment and delivery history. |
| Notification | Recipient inbox, replay cursors, SSE connections and simulated send receipts. |
| Search | Versioned restaurant and item projections, search jobs, popularity and the Elasticsearch read index. |

## 4. Order lifecycle

| Phase | Owner and decision | Failure boundary |
|---|---|---|
| Draft | Order allocates an ID and a deadline five minutes from creation. Editing invalidates the quote and preserves the deadline. | Expiry blocks edits, quotes and checkout even if the worker has stopped. |
| Quote | Restaurant validates one menu. Delivery prices a seeded route. Order shows the subtotal, fee, total and validity. | No stock reservation. Changed terms need fresh confirmation. Unknown locations and unsupported routes are distinct errors. |
| Checkout | Order revalidates the quote and commits an immutable snapshot, PAYMENT_PENDING and one payment request. | The same key and payload replay the saved result. A conflicting key reuse or competing checkout cannot start a second payment. |
| Approval | Payment reports its simulated decision. Order accepts cancellation until it commits approval. | The winning cancellation or decline prevents kitchen handoff. Late decisions remain auditable. |
| Kitchen intake | Order requests one ticket after approval. Restaurant accepts, rejects or times out. | Rejection ends the order before dispatch. The ticket omits delivery details. |
| Parallel work | On acceptance Order enters CONFIRMED and requests delivery. Kitchen prepares food while Delivery offers the job to eligible drivers sequentially. | Decline or timeout releases a reservation. The search deadline bounds waiting. |
| Pickup | Order combines READY and DRIVER_ASSIGNED. Delivery requires authorization for the current assignment. | Early commands fail without side effects. An old permission cannot authorize another driver. |
| Completion | The driver records pickup, start and completion. Delivery releases the driver. Order records DELIVERED and publishes order.delivered for Search. | Before pickup, failure requests kitchen cancellation. After pickup, failure creates a review record. |
| Observation | Order publishes customer progress on each visible change. Owner and driver notifications come from ticket and offer creation. | A disconnected stream or a stopped archive consumer cannot prevent fulfilment. |

### Two facts determine pickup

```mermaid
flowchart TD
    A["Restaurant accepts"] --> B["Kitchen prepares food"]
    A --> C["Delivery offers the job"]
    C -->|"Decline or expire"| D{"Time remains?"}
    D -->|Yes| C
    D -->|No| X["Fail delivery and request kitchen cancellation"]
    B --> E["Food ready"]
    C -->|Accept| F["Driver assigned"]
    E --> G{"Order has both facts?"}
    F --> G
    G -->|No| H["Wait for the other fact"]
    H -->|"Next fact"| G
    G -->|Yes| J["Authorize this assignment once"]
    J --> K["Pickup, delivery and completion"]
```

READY is a kitchen fact. READY_FOR_PICKUP is the Order decision after both facts. The customer can therefore see that food is ready while a driver is still being sought. Driver arrival is outside the simulation.

## 5. Time, location and operating assumptions

| Clock | Starts at | Decision at expiry |
|---|---|---|
| Draft · 5 minutes | Draft creation | EXPIRED if still a draft. An accepted checkout remains valid. |
| Ticket · 2 minutes | Pending ticket creation | Restaurant rejects an unanswered ticket. |
| Offer · 30 seconds | Reservation | Release this reservation and try the next candidate within the search budget. |
| Dispatch · 5 minutes | Delivery creation after acceptance | If still waiting, close pending offers and report NO_DRIVER. |

Only the draft duration is fixed by the requirement. The other clocks are configurable demo defaults. A driver already assigned is outside the search timer. A stalled preparation or missing driver raises an operator alert for investigation.

One seeded restaurant in zone A serves HOME_01 in A for €2.50 and HOME_02 in B for €4.50. HOME_03 in C is outside the simulated service area. Eligibility uses the pickup zone, then longest available time and driver ID. Travel estimates are display data. No external maps, GPS or automatic arrival decisions are needed.

## 6. Requirements and verification

The IDs below are stable references for the LLD and the implementation coverage matrix.

| ID | Observable requirement |
|---|---|
| MF-01 | Authenticate at the edge, then enforce resource ownership at the receiving service. Only public routes bypass authentication. |
| MF-02 | Allow one use of a privileged invitation even under concurrent registration. |
| MF-03 | Bind checkout to a fresh quote and draft version. A retry or competing checkout cannot create another payment request. |
| MF-04 | Serialize cancellation against the Order commit of approval. Open at most one kitchen ticket and none when cancellation wins. |
| MF-05 | Produce one simulated decision per order. A failure, duplicate or late success cannot reopen a terminal order. |
| MF-06 | Keep menu edits versioned and kitchen decisions owner-scoped. Reject unanswered tickets at their deadline. |
| MF-07 | Allow one delivery per order and one active assignment per driver. Only the assigned driver can progress it. |
| MF-08 | Persist one notification per source, recipient and channel. Replay authorized SSE updates across reconnects and deduplicate sender retries. |
| MF-09 | Serve a versioned catalog projection, hide archived items and rebuild the index without losing concurrent edits. |
| MF-10 | Commit state and outbox atomically. Handle duplicate, invalid and out-of-order inputs durably across restarts. |
| MF-11 | Retain raw records from six topics, including malformed inputs, independently of workflow progress. |
| MF-12 | Run reproducible demonstrations locally and through cluster ingress. Capture evidence and recover from a replica restart. |
| MF-13 | Enforce an absolute five-minute draft lifetime on every mutation, even when the expiry worker is offline. |
| MF-14 | Quote seeded routes without external location calls. Freeze the accepted fee and match drivers in the pickup zone. |
| MF-15 | Reserve one driver per pending offer. Respect driver consent, offer expiry and the independent dispatch deadline. |
| MF-16 | Authorize pickup once per assignment after both readiness and assignment, in either arrival order. Record pre- and post-pickup failures separately. |
| MF-17 | Protect ingress using a reverse proxy, scoped rate limits, deadlines, circuit isolation, connection limits and replica failover. |

## 7. Consistency and recovery

**Local decisions.** Order orchestrates handoffs. Payment, Restaurant and Delivery commit their own outcomes. Each producer writes business changes and an outbox record together. Each receiver durably applies or defers a fact before acknowledging it. PostgreSQL constraints enforce unique decisions. No workflow step assumes a global Kafka order.

**Failure containment.** Requests for menu and route prices run outside the checkout transaction. An unavailable dependency leaves the draft subject to its original deadline. A lost response is resolved by replaying the same key. Kafka outages delay outbox publication. An unreadable record is isolated for diagnosis. Search can lag, so checkout checks the authoritative menu.

**Audit and privacy.** The independent archive keeps raw messages, producer and recording times, correlation and causation IDs and Kafka coordinates. Current-state tables decide commands. Public history contains only authorized customer data. Use synthetic notes and addresses. Keep credentials, tokens and exact destination details out of shared messages.

## 8. Deployment and scope

Go 1.27.x, Chi, pgx/v5, sqlc and golang-migrate form the HTTP and database stack. Services use franz-go for Kafka, slog for structured logs and the official Elasticsearch Go client in Search. Use module-level Go tests and Testcontainers for integration behavior.

Local Docker Compose provides Kafka, Kafka UI, Elasticsearch and one PostgreSQL instance per stateful service. Go binaries may run on the host. Kubernetes uses an image and Deployment per application service, ClusterIP for service discovery, Ingress for the gateway, ConfigMaps for configuration and Secrets for credentials. Readiness, graceful shutdown, persistent infrastructure storage and migration order are part of deployment acceptance.

Ingress routes traffic to ready gateway replicas. The Go reverse proxy forwards to fixed internal Service names. Cluster networking selects ready backend endpoints for new connections. Token buckets are local to each gateway replica. Multiple replicas can admit more requests than a single replica. A shared global quota is outside this demonstration. Ordinary HTTP and long-lived SSE have separate limits and deadlines.

The demo covers three application roles, one restaurant per order, home delivery, one active delivery per driver, simulated approvals and sends, lexical search and a full event archive. The scope excludes real money movement, external location providers, a frontend, driver earnings, route optimization, promotions, analytics, Redis and full event sourcing.

## 9. Evaluation plan

| Question | Experiment | Evidence to retain |
|---|---|---|
| Can an expired draft enter checkout? | Pause the worker, test the boundary and hold a row lock across expiry. | Response code, status version, history and payment request count. |
| Do competing actors break exclusivity? | Race cancellation and approval, two dispatchers and one driver, then acceptance and expiry. | Winning transaction, ticket count, active offers, assignments and driver availability. |
| Does arrival order affect pickup? | Run food-first, driver-first and duplicate concurrent events. | Two independent progress changes, one pickup grant and no early pickup. |
| Is the system recoverable? | Restart a publisher, disconnect SSE, pause the archive and remove one gateway replica. | Event IDs, offsets, cursor replay, ready endpoints and final order state. |

Use synthetic fixtures and repeatable barriers. Report the observations separately from these planned outcomes.

## Historical source

The [original MealFlow design](https://docs.google.com/document/d/1H-ZmXWxpvgcUur1vD5Eo0q_3P6CGwHuE-QxbCeLgT4Y) records the earlier design. Use the linked lifecycle v2 for current business rules.
