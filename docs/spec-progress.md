# MealFlow specification progress

Track the 41 steps in the merge sequence of the [implementation spec](../03-mealflow-implementation-spec.md#2-merge-sequence). The [contribution rules](../contribution.md) control completion. Each step links to its [local manual test procedure](local-manual-testing.md).

**Baseline:** only the design and contribution documents exist. No implementation or acceptance evidence has been recorded. F01 has no step prerequisites; the other steps are waiting on their dependencies. Recompute readiness against the current target branch before starting work.

## Step checklist

- **Ready** means all Requires steps are merged into the target branch. A branch verified locally does not satisfy this milestone.
- **Plan** means scope, contracts, MF IDs and verification are identified.
- **Red** means the required acceptance or regression check demonstrated the missing behavior.
- **Green** means implementation and applicable fixtures/migrations are complete.
- **Auto** means the named acceptance check and applicable contribution gates passed, with actual evidence.
- **Manual** means the applicable local scenarios were exercised and observations recorded. If only a deterministic harness can exercise a boundary, record that harness and inspection as the manual procedure.
- **Merged** means the verified implementation was merged into the target branch.

Use ☐ for pending, ☑ for evidenced, and — for an explained non-applicable milestone. If blocked or failed, describe the reason and affected milestone in Evidence / blocker. Update a milestone only after observing the result. Record the exact revision and evidence in a linked PR or step record. Follow contribution.md for PR completion.

| Step | Owner | Requires | Ready | Plan | Red | Green | Auto | Manual | Merged | Evidence / blocker |
|---|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| [F01](local-manual-testing.md#f01) Repository and local harness | foundation | — | ☑ | ☑ | ☑ | ☑ | ☑ | ☑ | ☐ | [Verification evidence](evidence/F01.md) |
| [F02](local-manual-testing.md#f02) Envelope contract and example fixtures | contracts | F01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [U01](local-manual-testing.md#u01) User database and single-use registration | user-service | F01, F02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [U02](local-manual-testing.md#u02) Registration HTTP contract | user-service | U01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [U03](local-manual-testing.md#u03) Login and JWT verification contract | user-service | U02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [G01](local-manual-testing.md#g01) Gateway public and protected routing | api-gateway | U03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [G02](local-manual-testing.md#g02) Reverse proxy, budgets and safe forwarding | api-gateway | G01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [G03](local-manual-testing.md#g03) Rate limits, circuit isolation and SSE transport | api-gateway | G02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [B01](local-manual-testing.md#b01) Transactional outbox publisher | user-service | U01, F02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [R01](local-manual-testing.md#r01) Restaurant ownership, seeded catalog and public reads | restaurant-service | U01, G01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [R02](local-manual-testing.md#r02) Owner menu and description commands | restaurant-service | R01, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [R03](local-manual-testing.md#r03) Authoritative checkout quote | restaurant-service | R01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [D00](local-manual-testing.md#d00) Offline location fixtures and route quote | delivery-service | F01, F02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O01](local-manual-testing.md#o01) Order persistence and transition rules | order-service | F01, F02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O06](local-manual-testing.md#o06) Editable drafts and absolute expiration | order-service | O01, G02, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O07](local-manual-testing.md#o07) Assemble and invalidate customer quotes | order-service | O06, R03, D00 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O02](local-manual-testing.md#o02) Checkout, replay and expiry races | order-service | O07, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O03](local-manual-testing.md#o03) Inbox, pending inputs and replay worker | order-service | O01, F02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O04](local-manual-testing.md#o04) Cancellation cutoff and approval handling | order-service | O02, O03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [P01](local-manual-testing.md#p01) Deterministic approval simulator | payment-service | O02, O03, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [P02](local-manual-testing.md#p02) Missing decisions and late outcome recovery | payment-service + order-service | P01, O04 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [R04](local-manual-testing.md#r04) Kitchen ticket intake | restaurant-service | R02, O04, O03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [R05](local-manual-testing.md#r05) Owner decisions, preparation and ticket expiry | restaurant-service | R04 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [D01](local-manual-testing.md#d01) Driver availability and durable delivery intake | delivery-service | D00, R05, U01, O03, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [D02](local-manual-testing.md#d02) Concurrent matching and offer reservation | delivery-service | D01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [D04](local-manual-testing.md#d04) Driver consent, expiry and search deadline | delivery-service | D02, G02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [D03](local-manual-testing.md#d03) Assignment-scoped pickup and fulfilment | delivery-service | D04, G01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [O05](local-manual-testing.md#o05) Parallel kitchen and driver workflow | order-service | O03, O04, R05, D03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [A01](local-manual-testing.md#a01) Full-fidelity archive storage | order-service | F02, O01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [A02](local-manual-testing.md#a02) Archive consumer and timeline inspection | order-service | A01, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [N01](local-manual-testing.md#n01) Recipient-scoped notification creation | notification-service | O05, F02, O03, B01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [N02](local-manual-testing.md#n02) Recoverable simulated delivery worker | notification-service | N01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [N03](local-manual-testing.md#n03) Recipient SSE and replay across replicas | notification-service | N01, G03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [S01](local-manual-testing.md#s01) Recoverable catalog projection | search-service | R02, F02, O03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [S02](local-manual-testing.md#s02) Versioned indexing and catalog search | search-service | S01, G01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [S03](local-manual-testing.md#s03) Popularity and index rebuild | search-service | S02, O05 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [E01](local-manual-testing.md#e01) Two successful delivery timelines | system | O05, P02, D03, N02, N03, S03, A02, G03 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [E02](local-manual-testing.md#e02) Failure injection and recovery evidence | system | E01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [K01](local-manual-testing.md#k01) Package service images | deployment | E01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [K02](local-manual-testing.md#k02) Configure the thesis cluster | deployment | K01 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |
| [K03](local-manual-testing.md#k03) Verify rollout and recovery | deployment | K02, E02 | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | ☐ | — |

## Evidence record for each implemented step

Copy this template into the step's PR or a repository evidence document and link it from the table. Use synthetic data and retain IDs, timestamps and counts needed to reproduce the result.

- [ ] Step ID, MF IDs and acceptance ID
- [ ] Target branch, merged prerequisites and implementation revision
- [ ] Owning module, scope, changed contracts and relevant failure cases
- [ ] Test fixture, actor, initial state and failing reproduction (command and observed failure)
- [ ] Implementation summary, migrations/transaction/lock decisions, and recovery plan where applicable
- [ ] Named acceptance command and observed result, including proof the intended test executed
- [ ] Applicable formatting, module tests, vet, race, adapter, migration and producer/consumer checks with results
- [ ] Local setup, manual steps, expected and actual responses/states, row/event counts, offsets or cursors where relevant
- [ ] Failed, skipped or blocked checks, reasons and remaining work
- [ ] Scoped diff and documentation reviewed
- [ ] PR/merge revision and next eligible step

For each check record its result as PASS, FAIL, SKIP or BLOCKED. A proposed command is a plan until it has been run. Never include credentials, tokens, private keys or real customer data in evidence.
