# Redis Task Queue Keyspace Versioning and Migration

## Status

Design proposal for the next Redis delayed-queue implementation stage. This document does not change runtime key selection or migrate data.

## Why version the keyspace

The current Redis adapter uses fixed keys:

- `workflow:tasks:stream`
- `workflow:tasks:fencing`

The delayed-queue protocol adds a sorted-set index and payload hash. Redis Cluster requires every key touched by one Lua script to be in the same hash slot. The existing names do not provide a shared hash tag, so the current keyspace cannot be treated as Redis Cluster compatible.

Changing the existing names in place is unsafe: existing stream entries, consumer-group state, pending entries, and fencing tokens are operational state, not disposable cache data.

## Keyspace contract

Introduce a keyspace value object in the Redis adapter. It must derive every key used by the queue from one validated queue identity and one explicit keyspace version. No script or adapter method should concatenate key names independently.

### Version 1: legacy

Keep the current names byte-for-byte for compatibility:

| Purpose | Key |
| --- | --- |
| Ready stream | `workflow:tasks:stream` |
| Fencing hash | `workflow:tasks:fencing` |

The existing consumer group remains `gamelan-engine-group`.

Version 1 has no delayed-store keys and is not Redis Cluster compatible for multi-key scripts.

### Version 2: same-slot layout

Use one Redis Cluster hash tag per logical queue. The queue identifier must be normalized and validated before being inserted into the tag; do not permit braces or arbitrary user-controlled key fragments.

For the default queue:

- `gamelan:v2:{default}:tasks:stream`
- `gamelan:v2:{default}:tasks:fencing`
- `gamelan:v2:{default}:tasks:delayed:index`
- `gamelan:v2:{default}:tasks:delayed:payload`

All four keys share the `{default}` hash tag. For another queue, substitute a validated stable queue identifier. If identifiers can contain arbitrary Unicode or punctuation, derive a stable, bounded tag (for example, a lowercase hex digest) and keep the human-readable queue name in configuration/metrics, not in the Redis hash tag.

The consumer-group name should also be derived from a stable queue identifier, with a documented compatibility default. Group names are scoped to a stream, so v1 and v2 can coexist during a controlled migration without sharing group state.

## Configuration contract

Add a small immutable keyspace configuration/value object, not scattered `@ConfigProperty` values:

- `gamelan.task-queue.redis.keyspace.version`: `v1` or `v2`; default `v1` for existing deployments.
- `gamelan.task-queue.redis.queue-name`: stable logical queue identity; default `default`.
- `gamelan.task-queue.redis.consumer-group`: optional explicit group override; otherwise derive a versioned default.
- `gamelan.task-queue.redis.delayed.enabled`: default `false` until the production delayed path and migration are complete.

Validation requirements:

1. Reject unknown versions at startup.
2. Reject blank queue names and names outside the documented length/character policy.
3. Resolve all keys once and expose them as immutable values.
4. Verify all v2 script key arguments have exactly the same Redis Cluster hash slot in tests.
5. Do not allow a runtime configuration refresh to change keyspace while a queue instance is consuming.

Do not introduce arbitrary per-key overrides in the first version. They can silently split a Lua operation across slots.

## Migration policy

There must be no automatic dual-read or dual-write mode.

Reading both v1 and v2 streams can reorder work and deliver duplicates. Writing to both streams can create two independently acknowledged deliveries with different fencing histories. A dual mode would require a separate, durable migration protocol and is not a safe convenience fallback.

### Supported first rollout

1. Existing installations remain on v1 and retain the current behavior.
2. New installations may opt into v2 only after all scripts and adapter operations use the keyspace object.
3. The delayed queue remains disabled unless v2 is selected and the full delayed adapter path is enabled.
4. Redis Cluster support is claimed only after integration tests run against an actual Redis Cluster topology, not merely because the keys contain a hash tag.

### Existing v1 installation migration

Provide an explicit maintenance-window migration utility later; do not migrate from application startup.

Preconditions:

- Stop producers and all queue consumers.
- Verify no consumer is still executing a task from v1.
- Verify the v1 consumer group's pending count is zero.
- Capture a backup and record stream/group metadata.
- Verify no concurrent process can write to v1 during migration.

Migration algorithm:

1. Read the v1 consumer group's `last-delivered-id` and verify `pending == 0`.
2. Enumerate only entries after the group's last-delivered ID; older entries have already been delivered and acknowledged and must not be replayed.
3. Copy each unread entry's exact `payload` field to the v2 stream. Preserve the codec bytes; do not deserialize and reserialize.
4. Create the v2 consumer group at `0` so every copied unread entry is eligible for delivery.
5. Verify copied entry count and payload checksums against the source unread range.
6. Initialize the v2 fencing/delayed structures empty; there can be no active fenced delivery because the pending count was required to be zero.
7. Switch the application configuration to v2 and start exactly one controlled consumer cohort.
8. Verify queue depth, first delivery, acknowledgements, and metrics before restoring normal producer traffic.
9. Keep the v1 keys read-only until the rollback window expires; then archive or delete them only through an operator-approved procedure.

If the source group has pending entries, migration must abort. Do not attempt to translate PEL ownership, lease idle times, or fencing tokens in this first migration utility.

The migration utility must be restartable or fail without mutating source state. The simplest safe initial implementation is a dry-run report plus an operator-run copy into an empty v2 keyspace, with a final verification report. Never overwrite a non-empty v2 destination.

## Rollback

Before producers are re-enabled on v2, rollback means switching back to v1 because no new v2 work has been accepted.

After v2 accepts new work, switching configuration back to v1 is not rollback: it strands v2 work. A post-cutover rollback requires the reverse maintenance migration using the same quiescence and verification rules. Do not describe configuration flip-back as a safe rollback.

## Implementation sequence

1. Add and unit-test the immutable keyspace value object and strict configuration validation.
2. Refactor all existing Lua command builders and adapter calls to receive resolved keys; preserve v1 defaults exactly.
3. Add v2 keyspace tests that verify every multi-key script's keys share one hash slot.
4. Add Redis integration tests for v1 compatibility and v2 stream/group initialization.
5. Add delayed configuration and metrics, still disabled by default.
6. Wire delayed defer and promotion only after all ownership scripts use the resolved v2 keys.
7. Add a dry-run migration report and then an explicit maintenance migration utility.
8. Test restart, interruption, non-empty destination rejection, source pending rejection, and rollback boundaries.
9. Claim Redis Cluster support only after cluster integration tests cover every Lua operation and the consumer-group operations used by the adapter.

## Non-goals and safety boundaries

- This keyspace version does not itself make queue side effects exactly-once.
- Fencing tokens protect queue ownership, not arbitrary downstream databases or APIs.
- A common hash tag is necessary but not sufficient for Redis Cluster support; every script's keys, stream operations, consumer-group operations, and operational tooling must be tested against the supported Redis Cluster version.
- Do not trim stream entries or fencing metadata as part of migration until a separate retention protocol proves it cannot remove pending work or active ownership state.
