# Workflow-run event sequence and persistence revision audit

**Status:** implementation in progress on `feat/workflow-event-sequence-persistence-revision`; source and test changes are staged, CI is still required before this contract is considered verified.

## Executive finding

Gamelan currently uses one value, `WorkflowRun.version`, for two different concepts:

1. **Committed event sequence:** the domain aggregate advances its version by the number of committed events.
2. **Snapshot persistence revision:** PostgreSQL uses `workflow_runs.version` as an optimistic-lock revision and increments it once for each row update.

Those counters are not interchangeable. A commit containing multiple events advances the domain version by more than one, while the database trigger advances the row revision by exactly one. The current mapper also copies the domain version into the JPA `@Version` field. The new raw-SQL failure coordinator assumes the next persisted version is always `expectedVersion + 1`.

This is a correctness boundary, not a cosmetic naming issue. Do not expose the idempotent node-failure manager API until the two version concepts have explicit representations and the standard repository path and raw-SQL coordinator agree on them.

## Evidence in the current source

- `WorkflowRun.markEventsAsCommitted()` increments `version` by `uncommittedEvents.size()`.
- `WorkflowRun.markEventsAsCommitted(List<ExecutionEvent>)` increments by the number of events actually removed from the uncommitted set.
- `WorkflowRunTest.markEventsAsCommitted_advancesVersionByCommittedEventCount` and `markEventsAsCommitted_withEventSubsetCommitsOnlyPersistedEvents` explicitly assert event-count semantics, including partial commits.
- `WorkflowRunEntityMapper.toEntity` writes the domain snapshot version into `WorkflowRunEntity.version`.
- `WorkflowRunEntityMapper.toDomain` restores the domain version from `WorkflowRunEntity.version`.
- `WorkflowRunEntity.version` is annotated with JPA `@Version`.
- The initial PostgreSQL migration's `update_workflow_run_snapshot()` trigger sets `NEW.version = OLD.version + 1` on every update, independent of how many events were appended.
- `PostgresWorkflowRunSnapshotWriter` uses `workflow_runs.version` as a compare-and-set revision. Its trigger increments that value once for the snapshot update.
- `PostgresNodeFailureTransitionCoordinator.persistApplied` records `nextVersion = expectedVersion + 1`, irrespective of the number of committed events in the transition.
- `WorkflowRunCommitService` commits an event batch, advances the domain version by the committed event count, then updates the JPA snapshot.

## Concrete divergence

For a transition that commits three events from a persisted value of 12:

| Concept | Current behavior |
|---|---:|
| Domain version after event commit | 15 |
| PostgreSQL row version after one snapshot update | 13 |
| Coordinator's recorded next version | 13 |

After reloading, the mapper restores 13 as the domain version, losing the event-count watermark. Conversely, when a detached entity carries a domain version advanced by multiple events into a JPA `@Version` field, merge/optimistic-lock behavior must be proven; it cannot be assumed to represent the row's pre-update revision.

Single-event tests can conceal this because both counters happen to advance by one.

## Required model

Keep the two concepts separate and name them explicitly:

- **Event sequence / event watermark:** number (or final sequence number) of committed events represented by the aggregate snapshot. It advances by the count of events committed in the transaction. The event log remains authoritative; the snapshot field is a projection watermark.
- **Persistence revision:** monotonically increasing row revision used only for compare-and-set and JPA optimistic locking. It advances once per successful snapshot-row update, regardless of event count.

Recommended mapping:

- Keep `workflow_runs.version` as the persistence revision for compatibility with the existing JPA `@Version` and SQL CAS behavior.
- Add a distinct `workflow_runs.event_sequence` column, with matching entity field and snapshot mapping.
- Backfill `event_sequence` from the maximum `workflow_events.sequence_number` for each tenant/run; use zero for runs with no events.
- Preserve the domain's documented event-count behavior, but rename or wrap it as an event-sequence concept in a compatibility-safe way. Do not silently change the existing event-count contract to make the database fit.
- Ensure the aggregate carries both the event sequence and the persistence revision when loaded and updated. A repository update must compare the loaded persistence revision, then persist the next revision; it must never infer the row revision from the event sequence.
- The failure coordinator must compare the expected persistence revision, append events in the same transaction, update the event-sequence watermark by the committed event count, and persist both values with the operation ledger and wake-up intent.
- Store both values in the terminal operation outcome so exact duplicate responses remain stable and observable.

The precise public naming and compatibility bridge should be decided before implementation. Do not add a second loosely defined `version` field or reuse event count as a database row revision.

## Merged implementation — PR #412

PR [#412](https://github.com/andalus-ai/gamelan/pull/412) merged this implementation into `main` on 2026-12-20 without changing the historic domain event-count behavior:

- `WorkflowRun.getVersion()` remains the compatibility accessor for the committed event sequence watermark. `markEventsAsCommitted(...)` still advances it by the number of events actually committed, including partial batches.
- `WorkflowRun.persistenceRevision` is a separate aggregate value. `markSnapshotPersisted(...)` advances only this value after a successful repository flush.
- `WorkflowRunSnapshot` carries both `version` (event sequence, retained for compatibility) and `persistenceRevision`.
- `WorkflowRunEntity.version` remains JPA `@Version` and maps to persistence revision. A new `event_sequence` entity column maps to the event watermark.
- `V15__workflow_run_event_sequence.sql` is added to both distributed and standalone migration trees. Existing rows are backfilled from `MAX(workflow_events.sequence_number)`, defaulting to zero.
- The normal Hibernate Reactive repository flushes the merged row before copying the resulting optimistic revision back into the aggregate.
- The raw-SQL snapshot writer persists `event_sequence` while the database trigger advances `version` once. The node-failure coordinator validates the event watermark against the locked watermark plus the number of events in the command.
- Mapping tests and PostgreSQL integration coverage now include distinct counters and a multi-event transition.

The implementation is merged, but this is not a completed verification claim. The merge-commit CI and PostgreSQL integration suite must pass before the separated-counter behavior is treated as verified.

## Retry and wake-up intent

The failure coordinator's snapshot includes the node-execution JSON, including retry state and `retryAt`. The repository's general active-run recovery scan (`scanActiveRunsForRecovery`) reloads persisted active run snapshots; `WorkflowRecoveryAnalyzer` identifies retryable nodes with a non-null `retryAt`, separating already-due retries from future retry wake-ups. `WorkflowRecoveryService` then re-schedules future retry wake-ups through `RetryManager` and publishes a run wake-up for due retries. This is a real recovery path independent of the wake-up outbox, whose role remains coalescing delivery rather than schedule source of truth. Existing `WorkflowRecoveryServiceTest` covers due-retry wake-up publication and future-retry rescheduling with in-memory test doubles. PR [#415](https://github.com/andalus-ai/gamelan/pull/415) now adds two PostgreSQL checks: it writes a retry deadline with the snapshot and removes the outbox row to simulate acknowledgement/loss; then a separate active-run scan reloads the persisted JSONB into a fresh domain run and asserts that retry status, attempt, and deadline survive mapping. PR [#416](https://github.com/andalus-ai/gamelan/pull/416) adds a PostgreSQL-backed `WorkflowRecoveryService` integration test: it reloads an active run from the database, runs the actual recovery sweep, and verifies that the retry manager receives the tenant-scoped run/node/attempt schedule. A repeated sweep is asserted to use the same retry identity, while `InMemoryRetryManagerTest` verifies duplicate schedules coalesce into one queued retry. The test uses a mocked retry manager, so Redis-backed persistence, process-kill/restart behavior, and broker delivery remain unproven. `scanDueNodeWaits` / `DueNodeWait.fromSnapshots` are a separate WAITING-deadline path and should not be confused with retry recovery. The implementation must prove that:

There are two materially different retry-scheduler durability modes in the current implementation:

- `InMemoryRetryManager` is the `@DefaultBean`. Its retry queue is process-local. A restart loses queued entries, but a later active-run recovery sweep can reconstruct them from each persisted node's `retryAt`, provided the workflow snapshot remains durable and recovery is enabled.
- `RedisRetryManager` is selected only when `gamelan.scheduler.mode=redis`. It stores retry deadlines in Redis sorted sets and uses a separate processing set with expiring claims/requeue behavior. This makes the scheduler queue itself restart/re-delivery capable, subject to Redis persistence and availability configuration; it does not replace the PostgreSQL workflow snapshot as the authoritative retry state.

Existing `WorkflowRecoveryServiceTest` covers due-retry wake-up publication and future-retry rescheduling with in-memory repository/retry-manager doubles. `RedisRetryManagerTest` covers Redis command/claim behavior with mocks, not a real Redis restart. A new assertion in `PostgresNodeFailureTransitionIntegrationTest` verifies the failure coordinator writes `RETRYING`, the next attempt, and the exact `retryAt` into the PostgreSQL snapshot in the same atomic transaction as event history, operation ledger, and wake-up outbox. PR #417 adds a Testcontainers test, `PostgresRetryRecoveryIntegrationTest`, for PostgreSQL snapshot -> wake-up outbox acknowledgement/removal -> fresh recovery-service/repository instances -> tenant-aware future-retry scheduling. PR #420 adds the complementary due-retry case: PostgreSQL snapshot -> outbox acknowledgement/removal -> recovery sweep -> tenant-scoped run wake-up publication, while preserving the retry attempt and deadline. Both tests use the existing PostgreSQL repository and mocked scheduler/publisher boundaries; they prove recovery decisions and emitted requests, not durable scheduler queue execution. Require passing CI before treating either path as verified. The PostgreSQL + real Redis combination and real Redis restart/re-delivery remain unproven. `scanDueNodeWaits` / `DueNodeWait.fromSnapshots` are a separate WAITING-deadline path and must not be confused with retry recovery.

The required integration evidence is:

1. persist a retryable node snapshot with tenant, attempt, and `retryAt` through the PostgreSQL repository/coordinator;
2. acknowledge or remove its wake-up outbox row;
3. construct a fresh recovery service/repository view and prove the persisted snapshot still discovers the retry;
4. prove future retries are re-scheduled and due retries cause a run wake-up, without incrementing the attempt during discovery;
5. prove repeated recovery is idempotent and tenant-scoped; and
6. separately exercise Redis-backed retry claims/requeue across a manager restart if Redis scheduler mode is claimed durable; the new real-Redis test proves expired-claim recovery with a fresh manager and at-least-once redelivery, but does not restart Redis itself.

Do not add a second retry table until these existing snapshot-plus-recovery paths are shown to be insufficient. Do not describe the default in-memory scheduler as a durable queue.

## Implementation gates

1. Add domain and persistence tests demonstrating that event sequence and persistence revision evolve independently for zero-, one-, and multi-event commits, including partial event commits.
2. Add a migration to both distributed and standalone migration trees; verify clean install and upgrade/backfill from populated event history.
3. Update entity and mapper round trips to preserve both counters.
4. Make standard JPA repository updates use the actual loaded persistence revision and avoid detached-version fabrication.
5. Update the raw-SQL snapshot writer and failure coordinator to use explicit persistence-revision and event-sequence fields.
6. Add PostgreSQL integration tests for multi-event commits, stale writers, rollback, exact duplicate replay, concurrent first use, and cross-tenant isolation.
7. `PostgresRetryRecoveryIntegrationTest` proves future-retry reconstruction from persisted PostgreSQL snapshots after wake-up outbox removal, using fresh recovery-service instances and multiple tenants; require passing CI before claiming the behavior verified.
8. Add PostgreSQL-backed due-retry wake-up coverage and real Redis restart/re-delivery coverage before claiming those modes verified.
9. Only then expose a public idempotent failure API and update the compatibility/migration documentation.

## Scope and non-claims

The merged implementation changes runtime source and schema but does not expose a new public failure API. It does not claim that the coordinator is production-safe, that retry recovery is end-to-end proven, or that CI is green. The current transaction work remains an internal persistence implementation until the gates above pass.


## Redis retry manager restart integration evidence

`RedisRetryManagerRecoveryIntegrationTest` executes the production manager
against a real Redis Testcontainers instance. The first manager claims a due
entry and remains blocked in the publish step; a fresh manager instance then
observes the expired processing claim, restores it to the retry sorted set,
claims it, publishes the same tenant/run/node/attempt identity, and
acknowledges it. This validates manager-local in-flight state is not required
for recovery and makes the at-least-once duplicate window explicit.

**Verification status:** test source is added; CI/Testcontainers has not yet
passed for this change. Redis remains running during manager replacement, so
this is not Redis-server restart or AOF/RDB persistence proof. Add a separate
server-restart test with persistence enabled before describing Redis server
restart durability as verified.


## Redis AOF server-process restart evidence

`RedisRetryManagerPersistenceIntegrationTest` adds a real Redis Testcontainers
scenario with append-only persistence and `appendfsync always`. It verifies
that a due retry already claimed into the processing sorted set and a separate
future retry in the retry sorted set both survive a Redis server-process
shutdown/restart against the same data directory. A newly constructed retry
manager then recovers the expired processing claim, publishes the same
tenant/run/node/attempt identity, and acknowledges it without altering the
independent future retry.

**Verification status:** source and fixture changes are staged; CI has not yet
passed. This is Redis process restart using AOF in a persistent container
filesystem, not proof against loss of the underlying host/volume, cluster
failover, or coordinated PostgreSQL/Redis restart. Retry notification delivery
remains at-least-once.
