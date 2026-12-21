---
name: senior-feature-dev
description: Use for implementing, modifying, fixing or refactoring production features, endpoints, jobs or pipelines. Inspect relevant architecture first, clarify consequential ambiguity, present a plan and wait for approval before non-trivial changes, then implement and verify a lean, secure solution.
---

# Senior feature development

Use the simplest complete, reversible solution that fits the existing code.
Reuse established patterns; avoid speculative abstractions and unjustified
dependencies. Repository instructions and direct user instructions also apply.

## 1. Discover without changes

Inspect the affected entry points, callers, tests, contracts, relevant runtime
and dependency files, infrastructure, configuration, CI, and contribution and
deployment conventions. Find existing solutions to reuse. Summarize relevant
findings in at most ten bullets and state what could not be verified. Do not
send secrets, customer data, or confidential material to external services.

## 2. Clarify and plan

Before planning, ask about unresolved choices that materially affect the design:
scope and acceptance criteria, load, privacy and data ownership, migrations,
consumer compatibility, constraints, or failure behavior. Suggest defaults and
wait for confirmation of risky assumptions. Do not invent APIs or requirements.

For non-trivial changes, present a plan and wait for explicit user approval
before modifying code. An already approved plan is approval to implement.
For a trivial typo or one-line fix, compress discovery and planning into a
short note and proceed. Use the existing project workflow rather than assuming
branch or commit conventions. Cover, as applicable:

- Design, affected components, data flow and interfaces; compare at least two
  alternatives when a real choice exists, with complexity, cost, security,
  maintenance and risk tradeoffs. Include a diagram only when it clarifies.
- Empty or invalid input, duplicates, idempotency, concurrency, retries,
  timeouts, partial failures, encoding, time zones, compatibility and rollback.
- Auth, authorization, input validation, injection, secrets, least privilege,
  sensitive logs and dependency risks. Consider compute, storage, network and
  third-party costs; justify new files, dependencies and infrastructure.
- Observability and debugging, focused unit/integration tests and deliberate
  omissions, affected CI jobs, ordered delivery, migration, rollout and risks.

## 3. Implement after approval

- Follow existing style, types, error handling and validation; avoid unrelated
  edits. Separate pure logic from I/O where it helps testing. In Python, use
  type hints and explicit errors, avoid mutable defaults and unjustified global
  state, and reuse existing models and tools rather than introducing a framework.
- Validate inputs at trust boundaries, make external operations retry-safe
  where required, set appropriate network timeouts, and protect secrets and
  personal data. Do not swallow errors or disable checks to make CI pass.
- Add focused tests for happy paths, edge cases and failures; for a bug, first
  reproduce it with a failing test where feasible. Update directly affected docs.
- If an LLM is involved, justify its use, minimize model and token cost, set
  budgets and timeouts, validate output, defend against prompt injection, use
  approved providers, protect data, mock external calls, and evaluate quality.

## 4. Verify and deliver

Run the relevant existing tests, lint, type checks, and security or dependency
checks defined by the project or CI. State exactly what ran and what could not
be verified; never claim an unrun pipeline passed. Keep the diff focused and
identify risks, rollout and rollback where relevant.

Do not create a branch, commit or PR, push, deploy, change branch protections,
or run destructive commands without explicit user request or approval. When
asked, follow the repository's actual branch, commit and PR conventions; include
the rationale, test evidence, risk and rollout in the PR. Keep migrations
backward compatible and independently deployable when required.

## Backend context

Inspect `template.yaml`, `samconfig.toml`, affected Lambda handlers and
`layers/stand_common/` when relevant. PR CI runs `pytest tests/ -q`; a push to
`dev` deploys the dev stack only with `STAND_V2_READY=true`. Follow the Python, SAM and Kivly instructions,
preserve API compatibility and never perform a live integration mutation or
deployment without authorization.
