# Node-failure operation ledger

## Purpose

`workflow_node_failure_operations` is the durable idempotency ledger for a node-failure transition. It records the operation identity, the target node and attempt, a canonical request fingerprint, and the terminal result returned to callers.

It is deliberately separate from two existing persistence mechanisms:

- `workflow_processed_node_results` marks executor result delivery as processed. It does not preserve the result of a node-failure command.
- `workflow_run_wakeup_outbox` coalesces level-triggered wake-up delivery. It is mutable delivery state, not an immutable operation history.

## Identity and conflict rules

The primary key is `(tenant_id, run_id, idempotency_key)`. The caller's key is scoped to one tenant and one workflow run.

The request fingerprint is a lowercase SHA-256 digest over a versioned canonical representation of the complete failure request. That representation must include at least the target node, attempt, normalized error data, and retry/wakeup intent. Canonicalization must be deterministic across instances and deployments.

When an existing key is found:

- Matching fingerprint and target returns the stored `outcome` without applying another run mutation, appending events, or enqueueing another wake-up.
- A different fingerprint, node, or attempt is an idempotency-key reuse conflict. It must not mutate state.
- A new key may proceed only after tenant/run/node/attempt validation and the expected-version check.

The stored `outcome_status` distinguishes `APPLIED` from `STALE`. The JSON outcome is the complete stable response needed to replay the original result; it is not recomputed from the current run state.

## Transaction requirement

A successful operation must commit these writes in one PostgreSQL transaction using one caller-owned transaction connection:

1. The operation ledger row.
2. The tenant-scoped workflow-run snapshot compare-and-set.
3. The corresponding execution-history events.
4. The retry/wakeup outbox intent, when applicable.

No ledger row may be committed separately as a reservation or claim. If any write fails, all four effects roll back. Duplicate lookup and fingerprint comparison must occur under a concurrency strategy that serializes operations for the same run/key (for example, a tenant-scoped run-row lock followed by ledger lookup). The unique primary key remains the final race guard.

## Retention and deletion

The ledger has no automatic TTL. Deleting entries while clients may still retry would weaken the idempotency guarantee. Any future run-retention process must define a coordinated deletion policy for the run, history, outbox, and ledger, and document the maximum supported retry horizon.

The migration intentionally does not add a cascading foreign key to `workflow_runs`: the ledger must not disappear implicitly as a side effect of deleting a snapshot row. Retention is an explicit lifecycle decision.

## Scope

This migration establishes the durable schema only. It does not yet expose a new public failure API or claim that node-failure writes are atomic. The coordinator and integration tests must prove the transaction boundary before the contract is enabled.
