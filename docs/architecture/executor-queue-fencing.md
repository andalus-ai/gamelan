# Executor queue fencing contract

Gamelan queue fencing protects queue ownership mutations (acknowledge, renew and
defer). It does not automatically fence arbitrary side effects performed by an
executor against a database, object store, payment provider, or other external
system.

For fenced deliveries, the gRPC `ExecutionRequest` carries:

- `queue_lease_id`: stable identifier for the queue lease.
- `queue_fencing_token`: monotonically increasing ownership token for that queue
  entry. A value of zero means the delivery is legacy/unfenced.

Executors that need protection against stale workers should persist the highest
accepted fencing token in the same consistency boundary as the side effect and
reject requests with a lower token. The comparison and side effect must be atomic
(or use a storage-native conditional write/CAS). Merely checking the token before
starting work is insufficient because ownership can change before commit.

The fields are additive protocol fields. Existing dispatchers remain compatible
through the default `TaskDispatcher.dispatch(task, executor, context)` method,
which delegates to the legacy dispatch method. Transports must explicitly
override that method to propagate ownership metadata.

A queue fencing token is scoped to one queue entry, not globally unique across
all tasks. Consumers must pair it with `queue_lease_id` (and, where relevant,
the workflow/run and node identity) when storing their highest-seen token.


## Streaming protocol ownership envelope

The gRPC streaming protocol carries queue ownership as dedicated protobuf fields,
not inside the user-controlled task context:

- `ExecutionTask.queue_lease_id` and `ExecutionTask.queue_fencing_token`
  identify the delivery sent to an executor.
- `TaskAcknowledgement` echoes both values when accepting the delivery.
- `TaskResult` echoes both values when returning the outcome.

A fenced acknowledgement or result must match the exact lease ID and fencing
token associated with the current broker assignment. Missing, stale, or
mismatched ownership metadata must be rejected before the broker acknowledges
or the workflow run manager accepts the result. A legacy client may omit these
fields only for an unfenced assignment. Empty lease ID and token zero represent
the legacy/unfenced wire form; they must never downgrade a fenced assignment.

These fields are an additive wire-contract foundation. They do not by themselves
enable streaming fencing: broker persistence, dispatch-context propagation,
and server-side validation must be implemented before a streaming dispatcher
advertises fencing support or accepts fenced deliveries. Executors should still
use the token at the side-effect commit boundary for protection outside Gamelan.


## Broker contract and in-memory reference implementation

The gRPC stream broker API accepts a `DispatchContext` for assignment,
ownership verification, acknowledgement, and completion. Its compatibility
defaults permit unfenced work but reject fenced work unless a broker explicitly
implements ownership persistence and validation.

The in-memory broker stores the exact lease ID/token with each assignment and
includes it in `StreamedTask`. It rejects missing, stale, or mismatched context
for verification, acknowledgement, and completion. Legacy methods route through
the unfenced context, so they cannot acknowledge a fenced assignment.

The Redis broker has not yet implemented this ownership contract. It therefore
continues to fail closed for fenced stream assignments through the interface
default; do not enable Redis-backed streaming for fenced tasks until its metadata
persistence and atomic ownership checks are implemented.


## Redis streaming keyspace v2 design

`RedisGrpcTaskStreamKeyspace` defines the next Redis broker layout. It places
the executor inbox stream, task owner, stream message ID, assignment metadata,
and executor in-flight index under one task-derived Redis hash tag. The
assignment and lifecycle Lua scripts can therefore validate ownership and
mutate these records atomically without crossing Redis Cluster hash slots.

The partition is derived deterministically from the task ID and a configured
partition count. The count is a persistent layout parameter: changing it in
place would route the same task to a different hash slot and orphan its existing
records. A future migration must use an explicit versioned keyspace and move
consumer groups and pending entries safely; it must not silently change the
partition count.

### Assignment

The `grpc-task-stream-assign.lua` script provides an atomic, idempotent
assignment primitive. It appends the serialized payload to the partition inbox
and records owner, message ID, and the complete assignment envelope (executor
ID, lease ID, exact fencing-token string, and task ID) in one Redis script
invocation. The token is never converted to a Lua number, so the full signed
Java long range remains exact. Unfenced assignments explicitly persist an empty
lease ID and token `0`.

### Ownership verification and acknowledgement

The `grpc-task-stream-verify.lua` script atomically compares the owner key and
assignment envelope against the supplied executor, lease ID, and exact token.
The `grpc-task-stream-ack.lua` script performs the same validation and records
the acknowledgement timestamp in the executor's in-flight sorted set. ACK also
checks the task ID persisted in the envelope, preventing a valid assignment
context from being used to add an unrelated task ID to the in-flight index.
Mismatched ownership is rejected before any index mutation.

### Completion

The `grpc-task-stream-complete.lua` script validates executor, lease ID, exact
token, task ID, and the message-ID index before mutating state. It then performs
`XACK`, removes the in-flight member, and deletes the owner, message, and
assignment keys in one Redis script invocation. A stale context is rejected
before the pending entry or ownership indexes are changed. The script requires
the consumer group to exist and all five keys to share the task's partition hash
tag.

### Rollout boundary

These scripts remain isolated primitives, not a broker rollout. The current
Redis broker still uses its legacy keys and its consumer does not yet poll the v2
partitions. Do not route assignments through the v2 scripts until the consumer
has been moved to the same keyspace; otherwise work would be written to an inbox
that the current consumer never reads. Recovery, cleanup of abandoned leases,
and partition-aware consumption still need to be implemented and tested before
the Redis broker can advertise fenced streaming.

### Partition inbox discovery

The v2 keyspace exposes deterministic inbox and in-flight keys for an
executor/partition pair. Task placement is derived from the task ID, not from
the executor ID. Consequently, a Redis streaming consumer must poll all
configured partitions (64 by default) for its executor; polling only one
partition would strand tasks assigned to the others. Each partition's stream,
in-flight index, and per-task ownership metadata share that partition's hash
tag, so lifecycle scripts remain single-slot operations.

The partition count must be identical across all broker instances and retained
for the lifetime of the v2 keyspace. Partition fan-out and backpressure should
be implemented as an explicit consumer coordinator rather than hidden inside
the key derivation helper.


### Bounded partition poll planning

`RedisGrpcTaskStreamPartitionCoordinator` provides a pure, deterministic poll
planner for the v2 executor inboxes. It rotates the first partition between
poll cycles, limits the number of partitions selected in one cycle, and
distributes the requested task budget across the selected partitions. Its
output contains the partition-specific stream and in-flight keys so a future
consumer coordinator can keep polling and lease accounting aligned.

The planner deliberately performs no Redis I/O and does not own subscriptions,
timers, or task lifecycle state. This keeps fairness and capacity allocation
unit-testable without coupling them to Mutiny or Quarkus. It is not yet wired
into `RedisGrpcTaskStreamBroker`: production migration still requires
partition-aware pending-entry recovery, lease reclaim with ownership fencing,
and cancellation/backpressure integration as one end-to-end consumer lifecycle.


### Partition poll-cycle orchestration

`RedisGrpcTaskStreamPartitionPollCycle` executes the planner's bounded partition
selection concurrently through an injected asynchronous poll function. Results
are returned in planner order and each partition result is checked against its
assigned capacity. A poller that returns more work than its budget fails the
cycle; the coordinator never truncates a result and silently loses task
references.

The poll-cycle abstraction deliberately does not implement Redis operations.
The production adapter must supply group initialization, pending-entry recovery,
ownership/fencing validation, and bounded stream reads. It also remains
responsible for propagating cancellation to its Redis operations. The abstraction
does not make the v2 broker active and must not be treated as a complete consumer.


### Pending-entry recovery policy extraction

`RedisGrpcTaskStreamRecoveryPolicy` isolates the deterministic parts of pending
entry recovery from Redis I/O: it caps reclaim batches by available consumer
capacity, preserves task-ID ordering when pairing lease scores, and excludes
entries whose ACK lease timestamp is at or beyond the active cutoff. Missing
lease metadata remains eligible for recovery; it is not treated as proof of an
active worker.

The policy is shared by the existing Redis stream broker and is independently
unit-testable. This extraction does not yet make recovery partition-aware and
does not replace Redis ownership/fencing checks. A future v2 consumer must apply
the same policy per partition and atomically validate ownership before it makes
a reclaimed delivery visible to an executor.


### Partition-aware pending-entry recovery cycle

`RedisGrpcTaskStreamPartitionRecoveryCycle` composes the bounded partition
planner with an adapter-supplied pending-entry page fetcher. It maintains an
independent `XAUTOCLAIM` continuation cursor per partition, starts each
partition at `0-0`, and passes the planner's capacity as the maximum page size.
The adapter must return the server-provided next cursor unchanged; it must not
derive a cursor from the last message ID.

Every candidate in every selected page is checked through an injected ownership
verifier before any page is returned. A false or failed check rejects the cycle.
Cursor advancement is committed for all selected partitions together, only
after every page has been fetched and every candidate validated. Concurrent
overlapping cycles are detected through cursor versions and cannot overwrite a
newer cursor. Failed fetches, oversized pages, or ownership failures leave the
cycle's cursors unchanged.

This is a transport-neutral orchestration seam, not a Redis implementation.
It does not atomically combine `XAUTOCLAIM` with ownership verification; the
future Redis adapter must use the persisted assignment envelope and fencing
contract, and must handle entries claimed by Redis when later validation fails.
It also does not persist cursors across process restarts. The v2 broker remains
disabled until those adapter semantics, lease expiry, cancellation, and
backpressure are implemented and tested against Redis.


### Exact recovery-envelope verification

The `grpc-task-stream-recovery-verify.lua` script is the read-only validation
primitive for a stream entry returned by `XAUTOCLAIM`. Since Redis has already
transferred the pending-entry-list (PEL) ownership to the recovery consumer,
validation must compare more than the executor and fencing token. The script
checks the persisted owner, executor, lease ID, exact decimal fencing-token
string, task ID, assignment message ID, and separate message-ID index against
the claimed stream message ID.

The script deliberately does not acknowledge the entry, delete metadata, or
transfer ownership again. A failed check returns a rejection result and leaves
the PEL entry and assignment envelope untouched. The adapter must not expose
that entry to an executor. The recovery cycle must fail closed and retain its
continuation cursor so the partition can be retried. Because Redis has already
claimed the PEL entry, the adapter must retain a stable recovery consumer
identity and retry after the configured idle interval, or route the entry to an
explicit reconciliation path. It must never silently ACK or delete an entry
merely because its envelope is missing or stale.

This script is a validation primitive only. It does not yet connect Quarkus
Redis `XAUTOCLAIM` responses to the partition recovery cycle, and it does not
activate the v2 broker. That adapter and its end-to-end failure tests remain a
separate rollout gate.
