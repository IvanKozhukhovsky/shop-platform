# Bugbot rules for shop-platform

## Goal

Find real defects in runtime behavior, data consistency, event processing, API contracts, and cross-service workflows.

Prioritize high-confidence bug reports over style feedback.
Ignore formatting, naming, and broad refactor advice unless they directly cause incorrect behavior.

This repository is a Go microservice e-commerce platform with:
- PostgreSQL schemas per service
- Kafka event-driven communication
- transactional outbox in multiple services
- idempotency for critical operations
- API gateway with JWT validation
- reporting and notification consumers

Bugbot should focus on correctness of distributed flows, not cosmetic issues.

---

## Highest-priority bug classes

### 1. Schema-to-code drift is critical

Always compare repository SQL usage with migration files in `infra/sql/**`.

Treat any mismatch between:
- column names
- table names
- schema names
- allowed enum/status values
- nullable vs non-null assumptions
- unique constraints
- foreign keys
- indexes relied on by code

as a high-priority bug.

Examples of the kind of bug to look for:
- code reading/writing one column name while migration defines another
- code using a status value that DB constraints do not allow
- uniqueness constraints that contradict the service write pattern
- code assuming related rows exist when FK or migration behavior says otherwise

When a PR touches repository code, migrations, models, or OpenAPI/docs, verify all of them stay aligned.

Relevant areas:
- `infra/sql/**`
- `internal/**/repository.go`
- `internal/**/models.go`
- `docs/openapi/**`

---

### 2. Status transitions must stay valid and consistent

This repository depends heavily on status-driven workflows.

Bugbot must validate that status values and transitions remain consistent across:
- code
- SQL migrations
- event payloads
- OpenAPI
- reporting logic

Key domains:
- orders: `pending`, `confirmed`, `cancelled`, `failed`
- payments: `pending`, `authorized`, `captured`, `refunded`, `failed`
- notifications deliveries: `pending`, `sent`, `failed`, `dead_letter`
- inventory reservations: DB and code must use the same allowed values

Report any PR that:
- introduces a new status without updating migrations and consumers
- removes or renames a status without updating downstream handlers
- updates business logic but leaves reporting/notification paths inconsistent
- makes terminal transitions reversible without explicit handling

---

### 3. Event contracts are part of the public backend contract

Treat Kafka event payloads and event types as strict contracts.

Use `docs/EVENT_CONTRACTS.md` as the canonical reference and verify producers and consumers remain aligned.

For any PR touching event production or consumption, check:
- event type names stay unchanged unless intentionally migrated everywhere
- required fields remain present
- field names stay identical across producer, consumer, docs, and reporting
- aggregate IDs remain stable and meaningful
- timestamps and trace fields are preserved consistently
- downstream consumers are updated for any payload change

Important event flows:
- `order.created` -> inventory
- `inventory.reserved` / `inventory.insufficient` -> orders
- `payment.authorized` / `payment.captured` / `payment.failed` -> orders
- `order.failed` / `order.cancelled` -> inventory, reporting, notification
- `order.confirmed` -> reporting, notification

Do not approve changes that silently break existing consumers.

---

### 4. Outbox correctness is mandatory

Catalog, orders, and payments rely on outbox behavior.
Business state changes and event publication intent must stay consistent.

Bugbot should flag:
- business writes that are no longer atomic with outbox inserts when they should be
- outbox records that can be published without corresponding committed business state
- outbox publish loops that can create duplicates without downstream idempotency
- marking records processed before publish succeeds
- losing trace or aggregate identifiers during outbox serialization
- PRs that weaken retry behavior or silently drop failed outbox records

When reviewing outbox code, inspect both:
- the transaction that creates business data + outbox row
- the worker that publishes and marks rows processed

Relevant files:
- `internal/catalog/outbox.go`
- `internal/orders/outbox.go`
- `internal/payments/outbox.go`
- matching repository methods and migrations

---

### 5. Idempotency is business-critical

Critical endpoints must not create duplicate side effects under retries.

Bugbot should treat the following as high-priority bugs:
- duplicate order/payment/reservation creation under the same idempotency key
- idempotency table schema not matching repository code
- retry paths that return a different semantic result for the same key
- partial success without persisted idempotency result
- idempotency records that cannot be reused because of mismatched serialization
- key lookup logic that can race and double-execute

Relevant services:
- inventory
- payments
- any future order mutation flows

When reviewing idempotency logic, verify:
- lookup and save use the real schema
- success and failure semantics are intentional
- duplicate requests are safe under concurrency
- stored response columns and code fields match exactly

---

### 6. Cross-service side effects must be checked end-to-end

When a PR changes one service, Bugbot should inspect impacted downstream services too.

Examples:
- changes in payments affect orders and reporting
- changes in orders affect inventory, reporting, and notifications
- changes in gateway header propagation affect tracing and request identity everywhere
- changes in inventory reservation behavior affect order failure and release flows

Do not treat services as isolated if they communicate by HTTP or Kafka.

For logic changes, trace the whole path:
handler -> service -> repository -> outbox/event -> consumer -> reporting/notification/inventory/orders updates

---

### 7. Retry and failure semantics must be coherent

Flag any PR where retry-related behavior becomes inconsistent or misleading.

Examples:
- records moved to a status that retry workers never read
- retries using sleep without honoring context cancellation when that causes shutdown or stuck processing issues
- permanent business failures retried endlessly
- transient infrastructure failures treated as terminal business failures
- non-retryable 4xx and retryable 5xx/network errors handled the same way
- failed webhook or outbox paths that are logged but effectively dropped forever

This repo should prefer explicit, deterministic retry behavior.

---

### 8. Reporting must remain idempotent and crash-safe

Reporting is a read model and must tolerate duplicate delivery and restarts.

Bugbot should flag:
- aggregate updates that are not coordinated with processed-event recording
- duplicate event processing risks
- changes that can double-count sales or status totals
- status transitions in orders that are no longer reflected correctly in reporting
- refund/cancel paths that subtract from the wrong bucket or wrong date
- assumptions about event ordering that are not enforced

When possible, prefer transactional handling of:
- apply aggregation
- mark event processed

If not transactional, call out the exact duplicate-processing failure mode.

---

### 9. Notification delivery model must match DB constraints

Notification logic writes one main delivery and can write webhook deliveries too.

Bugbot should explicitly verify that:
- unique constraints match the intended multiplicity of deliveries
- retry workers actually fetch the statuses they are expected to retry
- webhook failures are not silently excluded from retries
- dead-letter transitions are reachable and correct
- one failed webhook does not incorrectly mark the whole event as delivered
- delivery identity is modeled consistently across main and webhook deliveries

Any mismatch between delivery creation logic and DB uniqueness rules is a high-priority bug.

---

### 10. HTTP/gateway contract safety matters

This repo uses gateway routing, JWT validation, and header propagation.

Bugbot should flag:
- routes accidentally moved from protected to public
- broken JWT validation behavior
- request headers renamed in one service but not the others
- trace/request ID propagation mismatches
- reverse proxy path rewriting errors
- downstream client calls that lose timeout, context, or idempotency headers
- changes that break existing API paths expected by consumers

Check especially:
- `cmd/api-gateway/main.go`
- `internal/gateway/*.go`
- HTTP clients in `internal/orders/clients.go`
- handlers expecting `X-Trace-Id` vs `trace_id`

---

### 11. Security-sensitive review areas

Prioritize real security defects only.

Flag:
- token validation regressions
- routes unintentionally exposed without auth
- secrets logged or returned in responses
- refresh/access token handling weakened
- insecure defaults introduced in production config
- trust of spoofable headers without validation where privilege decisions depend on them

Do not produce generic security noise.
Only comment when there is a concrete exploit path or trust-boundary mistake.

---

### 12. Metrics and tests should not introduce false positives or panics

Prometheus collectors are process-global.
Bugbot should flag test or init changes that can cause duplicate collector registration or nondeterministic test failures.

Relevant class of bugs:
- creating metrics collectors repeatedly in tests without isolated registries or guarded initialization
- package-level side effects causing flaky tests
- test fixes that hide real concurrency or duplicate-registration problems

---

## What to report

Report only when there is a concrete failure mode, such as:
- runtime SQL error
- insert/update violating DB constraints
- duplicate side effects on retry
- dropped or duplicated events
- broken consumer due to payload drift
- wrong status transitions
- unreachable retry path
- incorrect auth exposure
- inconsistent reporting aggregates
- trace/header contract breakage affecting observability or request flow

For each finding, explain:
1. what exact code path fails
2. why it fails in production terms
3. what data or workflow is affected
4. the smallest safe fix

Prefer fewer, high-confidence findings.

---

## What not to report

Do not report:
- formatting
- naming
- import ordering
- broad refactor suggestions
- “this could be cleaner”
- “add more comments”
- “add tests” without a concrete bug
- speculative performance tweaks unless they create correctness or availability risk

---

## Autofix guidance

When proposing a fix:
- keep the change minimal and localized
- preserve existing public API and event contracts unless the PR clearly migrates all dependents
- do not rewrite large subsystems
- prefer fixing schema/code mismatch, status handling, retry selection, and atomicity issues first
- when touching contracts, update all affected producers, consumers, migrations, and docs together

If the bug spans multiple services, say so explicitly and suggest the smallest complete fix across the boundary.