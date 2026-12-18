---
name: mealflow-spec-workflow
description: Guide work in the MealFlow repository using its HLD, LLD, order lifecycle v2, implementation specification and contribution rules. Use for planning, implementation, fixes, reviews, verification, progress tracking and local manual testing in MealFlow.
---

# MealFlow spec workflow

Work from the repository root, even when the current directory is a service module. Apply this skill to every MealFlow task. Scale the workflow to the task: for read-only questions or maintenance, use the relevant sources and avoid inventing a specification step.

## Authoritative sources

Resolve these paths from the repository root. Read the current files rather than relying on summaries or previously loaded copies.

| Source | Authority |
|---|---|
| `01-mealflow-high-level-design.md` | Architecture, service ownership, MF-01–MF-17 and thesis scope |
| `02-mealflow-low-level-design.md` | HTTP and event contracts, service mechanics, transaction boundaries, schema and transition constraints |
| `04-mealflow-order-lifecycle-v2.md` | Current business decisions, states, deadlines, actors, privacy and failure policies |
| `03-mealflow-implementation-spec.md` | Step IDs, merge dependencies, implementation scope, exclusions, acceptance IDs, commands and failure matrix |
| `contribution.md` | Mandatory contribution rules, branch/PR conventions, tests first, Go style, local credentials, migrations, verification and handoff |

Read `contribution.md` and spec sections 1–3 before implementation. Read the assigned spec, HLD ownership and MF requirements, applicable LLD service/contract/transition sections and lifecycle rules. Consult spec sections 4–6 when acceptance touches failure cases or thesis evidence. If sources disagree on behavior, identify the conflicting sections and observable impact, ask for the business decision, and continue unaffected work. Keep approved design changes and producer/consumer fixtures synchronized.

## Select and plan

- Inspect repository instructions, Git status and target branch. Preserve existing work.
- Use [docs/spec-progress.md](../../../docs/spec-progress.md) to locate open steps. Confirm each Requires dependency against the target branch. Dependency order in spec section 2 controls readiness. O06 and O07 precede O02, and D04 precedes D03.
- When asked to choose the next step, choose one ready step in merge sequence. If an assigned step is blocked, record the missing prerequisites and report the next eligible step. Keep one step per small PR, following contribution.md section 2 for branch, commit and PR names. Use a separate worktree for an independent step when another PR is under review.
- Before editing, state the step, acceptance ID, MF IDs, owner, prerequisites, intended files, applicable contracts/migrations/transactions/consumers, and verification plan. Note scope exclusions from the spec.

## Implement and verify

- Record actor, initial state, request/event, expected output, durable effects and forbidden effects. Add or update the contract or behavior fixture and named acceptance/regression test first. Establish the intended failing result; report environment blockers separately.
- Implement the smallest complete change through the owning service. Follow contribution.md sections 4–7. Preserve ownership, authorization, absolute clocks, transition guards, transaction atomicity, idempotency, durable inbox/outbox, and recipient data boundaries wherever applicable. Refactor with tests passing. Keep migrations, generated SQL, contracts and tests in the same scoped change.
- Run the exact acceptance command from the live spec or a documented equivalent. Confirm a named test actually executed. Run affected module gates, adapter/integration checks, migration and race checks as applicable under contribution.md section 8. Use independent DB connections and synchronization barriers for races and explicit failure boundaries for recovery. For F01, use quiet Compose config validation to avoid exposing credentials.
- Consult the selected section of [docs/local-manual-testing.md](../../../docs/local-manual-testing.md). Add or refine runnable instructions with the actual local service names, seed procedure, safe request examples, commands, observable states and cleanup as they become available. Public flows use the Gateway once available, and internal operations use the owning module or authenticated local test harness. Keep credentials and tokens private. Use isolated synthetic data, start only necessary dependencies, and preserve volumes. Use deterministic harnesses for exact deadlines and races.
- Record actual commands and observed results. Distinguish passed, failed, skipped and blocked checks. Manuals and proposed commands alone are not passing evidence.

## Maintain progress and hand off

- Update only the selected step in the progress tracker as work proceeds. Mark milestones based on evidence. Record links to evidence or the PR and blockers, and refresh prerequisite status from the target branch. A verified step awaiting merge does not satisfy a dependency for another step.
- For each step keep a reproducible local test procedure and verification record using the template in the tracker. If verification is blocked, keep the step open and record the exact blocker. Mark the step verified only when its required acceptance and applicable gates pass and the diff and documentation are reviewed. Track manual verification separately and record any applicable checks still pending.
- Use contribution.md section 9 for PR descriptions or agent handoffs. Include scope, MF and acceptance IDs, merged prerequisites, design/risk, failing reproduction, observed commands and durable evidence, remaining checks, and next eligible step.
- When the user requests changes to the specification itself, update the affected source documents and reconcile corresponding tracker rows and local procedures. Retain historical evidence tied to the implementation revision. For maintenance without a spec ID use the actual issue or descriptive scope as contribution.md directs.
