# Redis Task Queue Fencing Protocol

## Status

Implemented contract for the Redis Streams adapter. The adapter reports
`supportsFencingTokens() == true` only because delivery allocation, acknowledge, renew and
defer now validate and mutate ownership atomically in Redis. Keep this guarantee covered by
the Redis-backed integration tests; do not enable it in another adapter prematurely.

## Goals

- Prevent a worker holding an old delivery from acknowledging, renewing, or deferring work
  after another worker has reclaimed that stream entry.
- Make ownership validation and the corresponding Redis mutation one atomic operation.
- Preserve the existing Redis Streams consumer-group delivery model.
- Keep fencing backend-specific; the portable `TaskQueue` contract does not depend on Redis.

## Redis state

| Key | Type | Purpose |
| --- | --- | --- |
| `workflow:tasks:stream` | Stream | Existing task payloads and consumer-group pending state |
| `workflow:tasks:fencing` | Hash | Current positive fencing generation, keyed by stream entry ID |

A stream entry ID is unique and immutable. Its fencing generation starts at one on its
first successful delivery and increases every time the entry is successfully claimed for a
new delivery. A successful acknowledgement removes its hash field. A later stream entry
cannot reuse that ID.

The fencing hash is operational state, not a replacement for the Redis Pending Entries List
(PEL). The PEL remains the authority for the current consumer owner.

## Atomic ownership predicate

Every ownership-sensitive script must perform these checks in the same Redis Lua execution:

1. Read the exact PEL entry with `XPENDING stream group id id 1`.
2. Reject if the entry is absent.
3. Reject unless the PEL consumer equals the consumer that received the delivery.
4. Read the stored fencing generation and reject unless it equals the delivery token.
5. Where the operation is lease-sensitive, reject if PEL idle time has reached the configured
   reclaim threshold.

Never implement this as a Java-side `XPENDING` followed by a separate `XACK`/`XCLAIM`.
That sequence has a time-of-check/time-of-use race.

## Lua operation contracts

The following are behavioral contracts; production scripts should be stored as classpath
resources and invoked with all keys and arguments explicit.

### Allocate a delivery token

Keys: stream, fencing hash.

Arguments: group, stream entry ID, expected consumer.

- Verify that the PEL entry exists and is owned by the expected consumer.
- Increment the hash field with `HINCRBY`.
- Return the positive token.
- Return a negative sentinel if the delivery has already been claimed by another consumer.

Token allocation happens after `XREADGROUP` or `XAUTOCLAIM`. If allocation loses a race to a
subsequent claim, discard that delivery result; do not emit a tokenless task.

### Acknowledge

Keys: stream, fencing hash.

Arguments: group, stream entry ID, expected consumer, expected token.

- Apply the atomic ownership predicate.
- Execute `XACK`.
- Remove the fencing hash field only when the acknowledgement succeeds.
- Return a distinct stale-owner result when any ownership check fails.

The legacy `acknowledge(String messageId)` API must not bypass fencing for a currently
fenced entry. The Redis adapter must fail closed for that overload.

### Renew lease

Keys: stream, fencing hash.

Arguments: group, stream entry ID, expected consumer, expected token, reclaim threshold.

- Apply the atomic ownership predicate, including the exact stored fencing-token string and
  the PEL idle threshold.
- Execute `XCLAIM` for the same consumer with minimum idle time zero to reset the PEL idle
  clock.
- Return true only if Redis confirms the entry was claimed.
- A stale token must never reset the idle clock.

### Defer

Keys: stream, fencing hash.

Arguments: group, stream entry ID, expected consumer, expected token, serialized replacement
payload, and any stream fields required by the adapter.

- Apply the atomic ownership predicate, including the exact fencing token and lease idle
  threshold.
- Append the replacement entry with `XADD` using the same JSON task representation as the
  typed Redis Streams codec.
- Acknowledge the original entry with `XACK`.
- Remove the original fencing hash field.
- Perform all three mutations in one Lua script.

Do not implement fenced defer as client-side `XADD` followed by `XACK`: a crash between those
commands can duplicate work, and an ownership race can allow a stale worker to requeue a task.

## Delivery pipeline

```mermaid
sequenceDiagram
    participant W as Worker
    participant Q as RedisTaskQueue
    participant R as Redis

    W->>Q: consume
    Q->>R: XREADGROUP or XAUTOCLAIM
    R-->>Q: stream entry + PEL ownership
    Q->>R: EVAL allocate-token
    Note over R: Verify PEL owner and HINCRBY token atomically
    R-->>Q: positive fencing token
    Q-->>W: QueuedTask(messageId, leaseId, expiry, token)

    W->>Q: acknowledge / renew / defer
    Q->>R: EVAL ownership-sensitive operation
    Note over R: Verify consumer + token and mutate atomically
    R-->>Q: success or stale-owner result
```

## Compatibility and rollout

1. Deploy the Lua scripts and Redis-backed integration tests together.
2. Both new reads and reclaimed deliveries allocate a token after the PEL ownership change;
   a delivery whose allocation loses an ownership race is discarded.
3. Acknowledge, renew and defer all validate the current PEL owner and exact token inside the
   same Lua execution as their mutation.
4. The adapter reports `supportsFencingTokens() == true` only while all three operations
   remain active and covered by integration tests.
5. Do not silently treat missing fencing hash fields as token zero. A missing field for a
   positive-token delivery is a stale/invalid ownership result.

## Required integration scenarios

- First delivery receives token 1.
- Reclaim by a second consumer receives a greater token.
- Old consumer cannot acknowledge after reclaim.
- Old consumer cannot renew after reclaim, and a mismatched token cannot renew even when
  the PEL consumer name still matches.
- Old consumer cannot defer after reclaim.
- The current consumer can acknowledge, renew, and defer with its current token.
- Concurrent claim/token allocation never emits a delivery whose token belongs to a
  different consumer.
- A process restart does not reset fencing generations for still-pending stream entries.
- A Redis script error does not fall back to an unfenced command path.

## Redis Cluster key placement

The current legacy key names, `workflow:tasks:stream` and
`workflow:tasks:fencing`, do not share a Redis Cluster hash slot. The multi-key Lua
operations therefore require a single-node Redis deployment or a topology that routes both
keys to the same primary; Redis Cluster will reject them with `CROSSSLOT`.

Do not advertise Redis Cluster compatibility for this adapter until a versioned key migration
moves the stream and fencing hash into a common hash tag (for example,
`{workflow:tasks}:stream` and `{workflow:tasks}:fencing`) and includes a safe migration
strategy for existing stream data and consumer-group state.

## Failure semantics

A stale-owner result is not a transient Redis connectivity failure. It means the worker no
longer owns that delivery and must stop attempting queue mutations for it.

A Redis connectivity or script execution failure must not trigger a non-atomic fallback.
The caller should receive the failure (or the existing explicitly documented lease-renewal
diagnostic behavior) while preserving the safety invariant.

Fencing protects queue ownership mutations. It does not by itself prevent a stale executor
from producing external side effects. Downstream systems that require strict fencing must
also accept and validate the token, or use idempotency keys / transactional outbox patterns.
