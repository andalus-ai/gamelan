# Failure-Transition Schema and Mapping Audit

## Status

AB2.16b.1 investigation. This document records the schema compatibility findings
that must be resolved before introducing a PostgreSQL transaction port or failure
operation ledger.

No transaction port, failure operation table, or keyed node-failure API is introduced
by this audit.

## 1. Existing workflow-run row

The authoritative snapshot table is `workflow_runs`, introduced in
`runtime/gamelan-runtime-distributed/src/main/resources/db/migration/V1__initial_schema.sql`
and shared by the distributed and standalone runtime migration trees.

The current JPA entity is
`tech.kayys.gamelan.domain.WorkflowRunEntity`. Its persisted fields include:

- run, tenant, definition and definition-version identifiers;
- run status;
- context variables, node execution snapshots, execution path;
- suspension information, pending signals and compensation state;
- created, started, completed and last-updated timestamps;
- optimistic `version`.

The entity also declares a `metadata` JSONB field. However,
`WorkflowRunEntityMapper.toEntity(...)` and `toDomain(...)` do not read or write
that field. The initial SQL schema additionally declares `labels` and
`parent_run_id`, which are not represented in the current JPA entity.

These are schema/entity coverage gaps, not proof that the domain currently supports
those fields. A new persistence mapper must not invent semantics for them. Before
replacing the current persistence path, the project should decide whether each
database-only column is legacy/unused, belongs in the domain model, or must be
preserved as opaque extension data.

## 2. Domain snapshot mapping

`WorkflowRunEntityMapper` reconstructs a domain `WorkflowRun` from a persisted
`WorkflowRunEntity` and a separately loaded `WorkflowDefinition`.

The mapper's current behavior includes:

- serializing the domain run through `WorkflowRunSnapshot`;
- serializing node executions into `NodeExecutionSnapshot` JSON entries;
- resolving each restored node against the loaded workflow definition;
- restoring node status, attempt, start/completion/retry timestamps, wait deadline,
  output and error snapshot;
- restoring run version from the entity's JPA `@Version` column.

A raw-SQL implementation cannot safely treat the JSONB columns as arbitrary blobs
without preserving the same serialization contract. It must also preserve the
optimistic version invariant. The JPA `@Version` behavior is not automatically
replicated by a SQL `UPDATE`; the SQL command must explicitly compare and increment
the expected version or use an equivalent conditional update.

The mapper currently uses `Instant.now()` for `last_updated_at` when producing an
entity and does not carry that timestamp through `WorkflowRunSnapshot`. Any new
transaction adapter must make its timestamp policy explicit and consistent rather
than accidentally changing observable update behavior.

## 3. Wakeup outbox is not a failure-operation ledger

The existing table
`workflow_run_wakeup_outbox` is introduced by migration
`V10__workflow_run_wakeup_outbox.sql`.

Its `wakeup_key` is a primary key used to coalesce level-triggered wakeups. The
enqueue implementation uses `ON CONFLICT (wakeup_key) DO UPDATE`, replacing the
intent identity and payload for an existing key. This is intentional for a wakeup:
one pending notification is sufficient to prompt the orchestrator to converge.

It is not appropriate as the immutable record of a failure operation:

- the same wakeup key may represent multiple updates over time;
- enqueue can replace the intent ID and payload;
- delivery acknowledgement deletes the outbox row;
- it does not record the failure request fingerprint or APPLIED/DUPLICATE/STALE
  result.

The failure operation therefore needs its own durable ledger. The wakeup outbox may
still receive a delivery intent in the same transaction, but it must remain a
separate, coalescing delivery mechanism.

## 4. Existing transaction ownership

The PostgreSQL run repository is a Hibernate Reactive/Panache repository. Its
`withLock(...)` path opens a Panache transaction and pessimistically locks the run
entity. Its update path merges a `WorkflowRunEntity` through the Hibernate Reactive
session.

Execution history and wakeup outbox persistence use the Vert.x reactive SQL
`Pool`. Their methods execute SQL through the pool and do not accept a caller-owned
`SqlConnection` or transaction/session handle.

Consequently, a new coordinator cannot make these writes atomic by simply invoking
the current repository interfaces inside one Mutiny chain. The existing methods own
their transaction scopes and cannot join an externally supplied connection.

## 5. Safe implementation choice

The failure-transition persistence boundary should be introduced behind a narrow port,
but the first implementation must choose one actual transaction owner.

The following options require explicit proof before implementation:

### Option A — single Vert.x SQL connection

A PostgreSQL adapter owns one acquired `SqlConnection` and one transaction. It
performs the workflow-run row update, execution-history inserts, operation-ledger
write, and wakeup-outbox insert using that exact connection.

Before this option is selected, provide a mapper that round-trips the complete
supported `WorkflowRunSnapshot` state and preserves JPA version semantics. The
adapter must not call existing repository methods that open independent transactions.
The SQL row update must use a tenant-scoped predicate and expected version.

### Option B — one Hibernate Reactive session transaction

A Hibernate Reactive transaction owns the operation and all participating writes.
The workflow-run update, event inserts, operation ledger, and outbox insert must all
use the same reactive session/transaction. This requires a supported way to execute
the necessary native SQL through that session. Existing `Pool`-owned repository
methods cannot be reused unchanged.

Do not mix the two options in one command. In particular, do not open a Panache
transaction and then call `pgPool.preparedQuery(...)` expecting implicit transaction
enlistment.

## 6. Port boundary (proposal only)

Keep the domain-facing port independent of PostgreSQL types. Its request should
contain tenant/run/node/attempt identity, operation key, normalized error data and
retry/wakeup intent data. Its result should distinguish APPLIED, DUPLICATE and STALE,
with a deterministic conflict for reuse of a key with a different fingerprint.

The PostgreSQL adapter owns transaction execution and maps persistence outcomes to
the port result. The engine manager should not own SQL, entity mapping, transaction
coordination, or outbox row construction.

The existing non-keyed failure method remains unchanged until the adapter has proven
atomic behavior. In-memory support may be useful for unit tests but must not claim
cross-instance durability.

## 7. Required implementation gates

Before merging the runtime transaction port:

1. Document the canonical owner for `workflow_runs` schema and the shared migration
   location used by standalone and distributed runtime packaging.
2. Add round-trip tests for the supported `WorkflowRunSnapshot` and every
   `NodeExecutionSnapshot` field, including wait deadline and error details.
3. Add optimistic-version tests proving stale updates cannot overwrite newer run
   state.
4. Add a schema compatibility decision for `metadata`, `labels`, and
   `parent_run_id`; do not silently drop columns or invent domain fields.
5. Prove that the event-history and outbox writes use the same transaction handle as
   the run row and operation ledger.
6. Test rollback after each write stage and two independent engine instances racing
   on one operation key.
7. Verify both standalone and distributed runtime migration packaging.

## References

- `WorkflowRunEntity`
- `WorkflowRunEntityMapper`
- `PostgresWorkflowRunRepository`
- `PostgresExecutionHistoryRepository`
- `PostgresWorkflowRunWakeupOutbox`
- `V1__initial_schema.sql`
- `V10__workflow_run_wakeup_outbox.sql`
- `docs/architecture/idempotent-node-failure-contract.md`
- `docs/architecture/node-failure-transaction-boundary-audit.md`
