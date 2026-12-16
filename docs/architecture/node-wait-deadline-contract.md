# Node wait deadline contract

Status: design contract for the first durable node-wait deadline implementation.

## Scope

A node wait is a persisted workflow-state transition, not a sleeping executor thread and not a long-lived RPC. The executor reports `WAITING`; the engine records the wait; a later targeted signal or an expiry transition completes or fails that same node attempt.

The host application remains responsible for its external task record (assignee, form, business token, UI state and any host-specific due-date policy). Gamelan owns only the workflow node's wait lifecycle and optional engine deadline.

## Contract

### Deadline representation

- A wait may have no deadline (indefinite wait) or one absolute UTC instant, `deadlineAt`.
- Persist the absolute instant with the node attempt. Never persist only a relative duration: restart time must not extend or shorten the wait.
- The deadline belongs to the current node attempt. A retry creates a new attempt and must not inherit the prior attempt's deadline unless an explicit future policy says otherwise.
- Deadline precision is milliseconds; comparisons use an injected `Clock` in the portable domain layer. Production adapters may use UTC wall-clock time, while tests use a controllable clock.
- The first implementation supports one timeout outcome: expire the waiting node as a normal node failure with a stable `NODE_WAIT_TIMEOUT` error. Existing node retry policy then applies through the ordinary failure transition. No hidden timeout retry policy is introduced.

### Signal versus timeout

- Both targeted signal completion and deadline expiry must enter the same run aggregate transition boundary.
- The transition is valid only when run, tenant, node, attempt and current status match the persisted waiting state.
- The first transition committed under the repository's run-level lock / optimistic version wins. A later signal or timeout observes a non-waiting state and is a no-op (or a stable conflict for a stale attempt); it must never overwrite the winner.
- Repeated delivery of the same external signal remains idempotent under the existing signal idempotency key. A different late signal must not change a node already completed or timed out.
- A timeout event and a signal completion event carry stable event IDs and the node attempt. Replay must reconstruct the same terminal outcome.

### Scheduling and recovery

- The persisted deadline is the source of truth. A timer/scheduler is only a wake-up mechanism and may deliver duplicate or late wake-ups.
- A scheduler claims due waits using a fenced/atomic claim or delegates the transition to the repository's atomic run lock. A stale scheduler must not commit after losing its claim.
- On startup and periodically, recovery scans active runs for waiting nodes whose deadlines are due. This closes the crash window between persisting WAITING and publishing a timer wake-up.
- A late timeout is applied once when the engine next processes the due wait. It is not backdated as if it fired at the exact deadline; the event records actual processing time and retains the original deadline in metadata.
- No JVM-local scheduled future is authoritative. In-memory timers may optimize latency but may not be the only path to expiry.

### Query and tenancy

- Add a bounded global due-wait scan ordered by the stable `(tenantId, runId)` tuple. This lets a recovery worker discover tenants from persisted runs without requiring host-specific tenant enumeration. Tenant-scoped scans remain available for targeted operations. Do not load every run and scan it in application memory for distributed deployments.
- Add a tenant-scoped query for runs waiting on a node only when the repository can support it without exposing another tenant's run IDs.
- Queries are advisory. The transition must re-check tenant, attempt, deadline and WAITING status while holding the atomic mutation boundary.

## Implementation status and remaining gaps

Implemented:
- `NodeExecution` stores an optional absolute wait deadline for the current attempt.
- Snapshots, event replay, file and PostgreSQL mappings preserve the deadline.
- The aggregate exposes a deterministic timeout transition using the existing node failure/retry policy.
- gRPC carries the WAITING result status without renumbering existing protocol values.
- Repository adapters expose tenant-scoped keyset scans and a global keyset scan ordered by `(tenantId, runId)`. The global scan discovers tenants from persisted runs and avoids host-owned tenant enumeration.
- Due-wait query results are advisory candidates, not claims. Consumers must reload and revalidate under the same run lock used by signal completion.

Implemented runtime recovery:
- A Quarkus scheduler/recovery adapter now consumes the global scan on startup and periodically, with bounded pages per tick. It applies expiry through `WorkflowRunManager.expireWaitingNode`, which reloads the run and commits the timeout while holding the same run lock used by signal transitions.
- The scheduler is disabled by default. Enable it with `gamelan.workflow.node-wait.deadline.schedule.enabled=true`; tune `gamelan.workflow.node-wait.deadline.schedule.interval`, `gamelan.workflow.node-wait.deadline.schedule.page-size`, and `gamelan.workflow.node-wait.deadline.schedule.max-pages-per-tick`. Its cursor is an in-memory optimization only; restart always begins recovery from the start of the persisted global scan.
- The scheduler does not own a distributed lease. Multiple instances may discover the same candidate; correctness depends on the repository's run-level mutation boundary and manager revalidation, not on scheduler uniqueness.

Remaining:
- Add scheduler lifecycle, duplicate-delivery, concurrent signal/timeout, tenant isolation and recovery tests.
- Verify query plans and add/confirm production database indexes for the global scan.
- Confirm file and PostgreSQL scan conformance, including mutation between pages.

## Implementation sequence

1. Add a portable immutable wait specification and persist `deadlineAt` on `NodeExecution`, including snapshot/copy/restore and all adapter mappings.
2. Add a typed, replayable wait-start event carrying attempt and deadline; retain compatibility with legacy WAITING events that have no deadline.
3. Add the aggregate timeout transition and deterministic fake-clock tests. Signal and timeout must share the same aggregate mutation guard.
4. Add repository contract methods for tenant-scoped due-wait scans and prove atomic transition behavior for in-memory, file and PostgreSQL adapters.
5. Add a Quarkus scheduler adapter that periodically wakes due waits, with startup recovery and duplicate/late-delivery tests. Do not put scheduler implementation in the SPI.
6. Add conformance tests for restart, duplicate signal, concurrent signal, signal/timeout race, stale attempt, tenant isolation, clock boundary and replay.

## Non-goals

- Gamelan does not own human task assignment, forms, approval policy or external ticket lifecycle.
- A node wait does not suspend the entire workflow run.
- A waiting executor does not keep a gRPC call open.
- This contract does not promise exactly-once external side effects; consumers still need idempotency and compensation.
