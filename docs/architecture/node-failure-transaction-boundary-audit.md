# Node-Failure Transaction Boundary Audit

## Status

AB2.16b persistence audit. This document records the current PostgreSQL write path and
defines the smallest safe implementation boundary for the idempotent node-failure
contract in [idempotent-node-failure-contract.md](idempotent-node-failure-contract.md).

**No keyed node-failure API or cross-repository atomicity guarantee is implemented by
this audit.**

## Executive finding

The current PostgreSQL implementation does not commit the authoritative workflow-run
state, execution history, failure-operation identity, and retry wakeup intent in one
database transaction.

The existing run lock protects a mutation path, but the persistence writes are split
across transaction mechanisms. Consequently, adding an idempotency marker to the
current failure method would not close the crash windows described by the contract.

## Current write path

The relevant implementation is:

- `DefaultWorkflowRunManager` executes lifecycle mutations inside
  `WorkflowRunRepository.withLock(runId, tenantId, ...)`.
- `PostgresWorkflowRunRepository.withLock(...)` uses
  `Panache.withTransaction(...)`, loads the run with a pessimistic write lock, and
  invokes the supplied action.
- `WorkflowRunCommitService.commitEvents(...)` calls
  `ExecutionHistoryRepository.appendEvents(...)`, marks the domain events committed,
  and then calls `WorkflowRunRepository.update(...)`.
- `PostgresExecutionHistoryRepository.appendEvents(...)` uses
  `pgPool.withTransaction(...)` to append the event batch.
- `PostgresWorkflowRunRepository.update(...)` uses a Panache/Hibernate Reactive
  transaction to merge the run entity.
- Wakeup publication is handled through the separate
  `WorkflowRunWakeupPublisher` / wakeup-outbox path.

These operations are not one transaction merely because they are invoked from one
Mutiny chain or while the run lock is held. In particular, the history repository's
Vert.x pool transaction is not shown to participate in the Hibernate Reactive
transaction used by the run repository.

The current ordering also has observable partial-commit windows:

1. History append succeeds, but run update fails: history describes a transition that
   the authoritative run row may not contain.
2. Run state and history persist, but a subsequent retry/wakeup intent write fails:
   the transition is accepted but its required follow-up may not be durable.
3. A process crashes between separate repository calls: the caller cannot determine
   from a single durable operation record whether the failure was applied.

The signal path has a similar split: audit append, run mutation/update, and processed
signal marker are separate repository calls. Its idempotency behavior should not be
used as evidence that node failure already has an atomic transaction boundary.

## Why a new marker table alone is insufficient

A dedicated table with a unique key on
`(tenant_id, run_id, idempotency_key)` is necessary for cross-instance arbitration,
but it is not sufficient.

If the marker is committed before the run transition, a crash can consume the key
without applying the failure. If it is committed after the transition, a crash can
leave the transition applied without its marker. A process-local lock cannot resolve
either window across multiple instances.

The same transaction must own the idempotency outcome and the authoritative mutation.

## Target implementation boundary

Introduce a focused persistence command for the failure transition rather than adding
more sequencing logic to `DefaultWorkflowRunManager`.

The command should accept an immutable request containing:

- tenant ID, run ID, node ID, and expected attempt;
- opaque idempotency key;
- normalized error information;
- retry/wakeup reason and any data needed to construct the wakeup intent.

It should return a typed outcome: `APPLIED`, `DUPLICATE`, or `STALE`; key reuse with
a different operation fingerprint must return a deterministic conflict.

For PostgreSQL, one adapter-owned transaction must:

1. Acquire/validate the tenant-scoped operation identity using a database uniqueness
   constraint.
2. Load and validate the authoritative run/node/attempt state under the appropriate
   row lock or conditional update.
3. Apply and persist the run transition.
4. Persist the resulting execution events and the final idempotency outcome.
5. Insert the retry/wakeup outbox intent when required.

A duplicate must return the recorded outcome without repeating the state transition,
event append, or outbox insertion. A failed transaction must leave none of these
effects committed.

The implementation should reuse the existing wakeup outbox delivery/reconciliation
mechanism, but the outbox row must be inserted in the same transaction as the failure
transition. Publishing to Vert.x EventBus or another transport remains asynchronous
and occurs after commit.

## Persistence design decision to make before coding

The current run entity is persisted through Hibernate Reactive/Panache while execution
history and wakeup outbox components use the Vert.x reactive SQL pool. The next
implementation change must choose and prove one shared transaction owner.

Preferred direction: a dedicated PostgreSQL failure-transition adapter owns a single
Vert.x `SqlConnection` transaction and performs all participating writes through that
connection. It should use an explicit, narrow persistence mapper for the workflow-run
state and event/outbox rows rather than reaching across repositories that open their
own transactions.

Before adopting this direction, inspect the workflow-run entity schema and mapper to
ensure the SQL representation preserves all domain fields and optimistic/version
semantics. If this cannot be done safely in one focused change, first introduce a
shared transaction/session abstraction that both the run and history persistence
adapters can actually join. Do not simulate participation by nesting independent
`withTransaction` calls.

In-memory implementations may provide deterministic single-process semantics for
unit tests, but must advertise that they do not provide cross-instance durability.
The legacy non-keyed API remains source- and behavior-compatible.

## Suggested decomposition

1. **AB2.16b.1 — transaction port and schema mapping**
   - Document and test the single-connection transaction owner.
   - Define immutable failure-operation request/result types in the appropriate SPI.
   - Add a dedicated operation ledger migration with tenant-scoped uniqueness and
     operation fingerprint fields.
   - No public keyed manager API yet.
2. **AB2.16b.2 — PostgreSQL atomic command**
   - Implement the command with run state, events, operation outcome, and wakeup
     outbox in one transaction.
   - Keep SQL and mapping code in focused adapter classes; do not enlarge the run
     manager into a persistence coordinator.
3. **AB2.16b.3 — engine API integration**
   - Add the additive keyed `failNodeExecution` overload.
   - Preserve legacy behavior for existing callers.
   - Reject blank keys and conflicting fingerprints deterministically.
4. **AB2.16b.4 — Wayang integration**
   - Pass stable key `wayang-wait:<token>:fail` from the native wait adapter only
     after the durable Gamelan capability is available.
5. **AB2.16b.5 — recovery and acceptance**
   - Verify outbox delivery after commit-before-publish crashes.
   - Run multi-instance and restart tests against PostgreSQL, not only mocks.

## Required tests

- Same tenant/run/key and same fingerprint: first call `APPLIED`, retry `DUPLICATE`.
- Same key with another node, attempt, or fingerprint: deterministic conflict.
- Distinct keys for successive attempts remain independent.
- Two independent engine instances race on the same key: one transition and one
  outbox intent.
- Inject failure after each write stage: transaction rollback leaves no partial state.
- Commit succeeds but publisher is unavailable: the outbox later delivers without
  reapplying failure.
- Stale attempts and terminal runs do not mutate state.
- Tenant A cannot observe or replay Tenant B's operation.
- Existing non-keyed callers retain their compatibility behavior.

## Explicit non-goals

- Exactly-once execution of arbitrary external node side effects.
- Treating a process-local lock or map as distributed idempotency.
- Reusing the signal marker table as a generic failure-operation ledger without a
  separate operation fingerprint and lifecycle.
- Retrofitting atomicity by adding only a new method parameter or a sequence of
  independent repository calls.

## Audit references

- `DefaultWorkflowRunManager`
- `WorkflowRunCommitService`
- `WorkflowSignalCommitService`
- `PostgresWorkflowRunRepository`
- `PostgresExecutionHistoryRepository`
- `PostgresWorkflowRunWakeupOutbox`
- `docs/architecture/idempotent-node-failure-contract.md`
