# Idempotent Node-Failure Transition Contract

## Status

The engine SPI now defines an immutable `NodeFailureTransition` request,
`NodeFailureTransitionOutcome`, and `NodeFailureTransitionStore` port. This is
only the persistence boundary contract: no PostgreSQL or in-memory adapter,
keyed manager API, migration, or cross-instance idempotency guarantee is
implemented yet.

The existing `failNodeExecution` API remains unchanged until a durable
transition can satisfy the requirements below.

## Problem

Wayang native waits can retry delivery after an uncertain response. A completion can
use Gamelan's idempotent `Signal` path, but failure currently enters
`WorkflowRunManager.failNodeExecution`, which has no operation identity.

Adding a key parameter and checking a marker before or after the current failure
transition is insufficient:

- Mark-before-transition can lose the failure if the process crashes after writing
  the marker.
- Transition-before-mark can apply the failure again if the process crashes before
  recording the marker.
- A process-local lock does not protect multiple Gamelan instances.

The idempotency decision and state transition therefore need one durable atomic
boundary.

## SPI boundary

The additive SPI request is `NodeFailureTransition` in
`gamelan-engine-spi`. It carries tenant, run, node, expected attempt, opaque
idempotency key, normalized `ErrorInfo`, and wakeup reason.

`NodeFailureTransitionStore.apply(...)` returns one of:

- `APPLIED`: this call applied the failure transition.
- `DUPLICATE`: the same operation identity and fingerprint were already accepted.
- `STALE`: the expected node attempt is no longer current.

A key reused with a different operation fingerprint must fail deterministically;
it must never be reported as `DUPLICATE`. The SPI port does not own transaction
implementation details and must not be implemented with a process-local map while
claiming durable semantics.

## Operation identity

The durable uniqueness scope is:

`tenant_id + run_id + idempotency_key`

The persisted operation must also record and validate the target `node_id` and
`attempt`. Reusing a key with a different target or attempt is a conflict, not a
successful duplicate.

Keys are opaque, nonblank values supplied by the trusted execution adapter. They
must not be derived only from node ID or payload: a later wait on the same node is a
new logical operation.

## Atomic transition requirements

The durable implementation must commit these effects as one logical operation:

1. Claim the idempotency identity under a database uniqueness constraint.
2. Validate tenant, run, node, and attempt against the authoritative run state.
3. Apply the node failure transition.
4. Persist resulting workflow events and the idempotency outcome.
5. Persist retry scheduling intent or an outbox record when a retry is due.

A duplicate with the same identity and same operation fingerprint returns
`DUPLICATE` without repeating state mutation, retry scheduling, or wakeup publication.
A key reused with a different fingerprint returns a deterministic conflict.

The implementation must use a transaction boundary shared by the authoritative run
state, event history, and idempotency record. If the configured repositories cannot
participate in that transaction, the keyed API must fail closed or use a durable
inbox/outbox protocol; it must not silently fall back to a process-local map.

Wakeup publication must be repeatable or driven by a transactional outbox. A crash
after commit but before publication must not lose the wakeup.

## Tenant isolation

Every keyed lookup, claim, transition, and acknowledgement is tenant-scoped. The
tenant must be taken from the authenticated/trusted execution context and checked
against the persisted run. A missing tenant must not broaden a keyed lookup to all
tenants.

## Compatibility and migration

- Keep the existing `failNodeExecution` signature for current callers.
- Do not reinterpret existing non-keyed calls as idempotent.
- No destructive migration of workflow history or existing processed-signal rows.
- Add a dedicated migration for the new failure-operation identity only when the
  implementation is ready.
- Document behavior for in-memory/test repositories separately; they cannot claim
  cross-instance durability.

## Required tests

1. Same key, same run/node/attempt/error: first call is `APPLIED`, retry is
   `DUPLICATE`; state, events, retry intent, and wakeup intent occur once.
2. Same key with a different node or attempt: deterministic conflict.
3. Different keys for successive attempts on the same node: both are independently
   accepted when their attempts are current.
4. Two engine instances race on the same key: exactly one transition is applied.
5. Crash after idempotency claim but before transition: retry can complete the
   operation; no permanently consumed key.
6. Crash after transaction commit but before wakeup publication: outbox/reconciler
   publishes the wakeup without reapplying failure.
7. Stale attempt and terminal run: no state mutation and deterministic outcome.
8. Tenant A cannot inspect, claim, or replay Tenant B's operation.
9. Existing non-keyed API behavior remains covered by compatibility tests.

## Implementation boundary

This is an engine contract, not a Wayang-specific feature. Wayang should supply a
stable wait-operation key such as `wayang-wait:<token>:fail`, but Gamelan owns the
durable deduplication and workflow state transition. The Wayang adapter must not
pretend that a local retry cache provides this guarantee.
