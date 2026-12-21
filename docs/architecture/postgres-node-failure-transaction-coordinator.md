# PostgreSQL node-failure transaction coordinator

## Scope

`PostgresNodeFailureTransitionCoordinator` is the persistence boundary for a prepared
node-failure transition. It is intentionally package-private and is not wired into the
public `WorkflowRunManager` API yet.

The command contains a prepared `WorkflowRunEntity` snapshot, the expected persistence
revision, the normalized operation identity/fingerprint, domain events, and the
level-triggered wake-up event. The snapshot also carries the committed event watermark
in `event_sequence`; these counters are independent. Domain transition construction
remains the responsibility of the workflow-run manager.

## Transaction sequence

The coordinator runs the following sequence inside one
`Pool.withTransaction` callback and passes that callback's SQL client to every adapter:

1. Lock `workflow_runs` by both `run_id` and `tenant_id` using `SELECT ... FOR UPDATE`; read both `version` (persistence revision) and `event_sequence` (event watermark).
2. Read the operation ledger using `(tenant_id, run_id, idempotency_key)`.
3. If an operation exists, compare node, attempt, and canonical request fingerprint.
   Return its stored outcome for an exact duplicate; reject key reuse for a different
   request. No snapshot, event, or wake-up write is performed.
4. If the locked persistence revision differs from the command's expected persistence
   revision, insert a terminal `STALE` outcome and return without applying the transition.
5. For an applicable command, require the prepared snapshot's event watermark to equal
   the locked event watermark plus the number of events in the command.
6. Otherwise insert the terminal `APPLIED` outcome inside the still-uncommitted
   transaction. This is not a separately committed provisional claim.
7. Update the run snapshot and `event_sequence` through the caller-owned client; the
   database trigger advances the persistence revision exactly once.
8. Append domain events through the same client.
9. Enqueue the wake-up outbox intent through the same client.
10. Commit once when the transaction callback completes.

Any failure after step 5 aborts the transaction, rolling back the ledger outcome,
snapshot, events, and wake-up intent together. The workflow-row lock serializes first-use
requests for a run even when no operation-ledger row exists yet. The ledger primary key
remains the final uniqueness guard.

## Important boundaries

- The coordinator does not call Hibernate Reactive/Panache and does not start nested
  transactions.
- The snapshot writer updates only its audited snapshot columns; it does not overwrite
  `metadata`, `labels`, or `parent_run_id`.
- The existing wake-up outbox remains a coalescing delivery mechanism, not the operation
  ledger.
- The existing processed-node-result table remains an executor result-delivery marker,
  not the failure-command ledger.
- The public failure API is deliberately unchanged. The manager must still be adapted
  to construct the command from a domain transition, and the public API must not be
  enabled until rollback and multi-connection PostgreSQL tests prove the full boundary.

## Required verification before API integration

1. PostgreSQL integration test: applied transition persists snapshot, events, ledger, and
   wake-up intent.
2. Rollback test: force event append or outbox enqueue to fail and assert none of the
   four writes commit.
3. Duplicate test: two independent database connections submit the same key and receive
   one application plus one duplicate response.
4. Conflict test: same key with a different fingerprint/node/attempt is rejected without
   mutating the run.
5. Stale test: a persistence-revision mismatch persists a replayable `STALE` outcome and performs no
   snapshot/history/outbox write.
6. Multi-event test: event watermark advances by the committed event count while the persistence revision advances once.
7. Retry recovery test: acknowledge or remove the wake-up and prove the active-run recovery scan recreates a due retry from the persisted node `retryAt`.
8. Packaging test: verify the canonical V13 operation-ledger and V15 event-sequence migrations are applied by both standalone and distributed runtime packaging.

## PostgreSQL integration coverage

PostgresNodeFailureTransitionIntegrationTest runs against an isolated PostgreSQL 16 Testcontainer and verifies:

- An applied transition commits the run snapshot, execution history, terminal ledger outcome, and wake-up intent.
- A duplicate history event forces a failure after the ledger and snapshot writes have been issued; the transaction rolls all of them back.
- An exact replay returns DUPLICATE without repeating side effects.
- Two concurrent first-use submissions with the same key serialize on the run row and produce one APPLIED plus one DUPLICATE.
- Reusing the key with a different fingerprint is rejected without additional writes.
- A stale expected version persists a replayable STALE outcome without changing the snapshot, history, or outbox.

The integration fixture creates only the database objects used by these tests. The production migration remains authoritative. The V13 operation-ledger migration is kept aligned in the distributed and standalone migration trees. V15 adds `workflow_runs.event_sequence` in both trees and backfills it from the durable event log.

The coordinator remains package-private and the public manager API remains unchanged until the PostgreSQL integration suite and the full repository CI pass. The version-separation implementation merged in [PR #412](https://github.com/andalus-ai/gamelan/pull/412); merge-commit CI and PostgreSQL integration verification are still pending. Do not treat the behavior as verified until those gates pass.
