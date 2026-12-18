# MealFlow repository instructions

These instructions apply throughout the MealFlow repository, including all service directories.

At the start of every task in this repository, read and apply the [mealflow-spec-workflow skill](.agents/skills/mealflow-spec-workflow/SKILL.md). This is required even if the user does not mention the skill or automatic discovery does not select it.

Use the current repository documents as sources of truth:

- [High-level design](01-mealflow-high-level-design.md) for architecture, ownership and MF requirements.
- [Low-level design](02-mealflow-low-level-design.md) for technical contracts and invariants.
- [Order lifecycle v2](04-mealflow-order-lifecycle-v2.md) for business rules, states, deadlines and failure policy.
- [Implementation spec](03-mealflow-implementation-spec.md) for step scope, dependencies and acceptance checks.
- [Contribution rules](contribution.md) for the required development and verification process.

Keep the [spec progress tracker](docs/spec-progress.md) and [local manual test guide](docs/local-manual-testing.md) current for each affected step. Verify prerequisites against the target branch, implement one ready step per small PR, and record actual evidence before marking a step verified. If a business rule or contract conflicts across documents, follow the conflict resolution process in contribution.md.
