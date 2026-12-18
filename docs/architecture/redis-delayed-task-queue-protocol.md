# Redis Delayed Task Queue Protocol

## Status

Design proposal. This document describes the next Redis queue capability after atomic fencing. It does not change the current adapter behavior.

## Problem

`TaskQueue.defer(queuedTask, delay, reason)` represents a delayed requeue. The current Redis adapter serializes the replacement task, waits for the requested delay in the caller, and only then runs the fenced Lua script that appends the replacement and acknowledges the original delivery.

That implementation is safe for short delays only while the original PEL ownership remains with the current consumer. It has two operational drawbacks:

- The worker's in-flight slot remains occupied for the entire delay.
- If the delay exceeds the Redis reclaim-idle timeout, another consumer can reclaim the original entry before the defer script executes. The original worker then correctly fails the fenced mutation, but the requested defer is not completed by that worker.

A durable delayed queue should release the original delivery immediately and let Redis make the replacement visible only when its due time arrives.

## Goals

- Preserve the `TaskQueue.defer` contract: successful defer atomically relinquishes the current delivery and schedules exactly one replacement.
- Do not keep a worker slot or PEL entry occupied for the delay.
- Preserve queue metadata and the exact configured `NodeExecutionTask` codec payload.
- Keep ownership validation, scheduling, and acknowledgement atomic.
- Recover delayed work after process restarts.
- Promote due work in bounded batches.
- Keep the portable queue contract independent of Quarkus and Redis.

## Non-goals

- Guarantee exactly-once execution of task side effects. Fencing protects queue ownership; executors still need idempotency or downstream fencing for external effects.
- Implement arbitrary calendar/cron scheduling. This protocol handles relative delays and absolute due timestamps.
- Make Redis Cluster support implicit. Key-slot compatibility must be solved explicitly before enabling cluster deployment.

## Key layout

The current adapter uses separate stream and fencing keys. Redis Lua scripts with multiple keys require those keys to share a hash slot in Redis Cluster. The existing names do not contain a common hash tag, so the current multi-key scripts should be treated as standalone/Sentinel-compatible unless cluster slotting is addressed.

For a versioned cluster-compatible layout, use a common hash tag per queue:

- `gamelan:{tasks}:stream` — ready stream consumed by the consumer group.
- `gamelan:{tasks}:fencing` — current fencing token by ready-stream entry ID.
- `gamelan:{tasks}:delayed:index` — sorted set; member is a stable delayed-record ID, score is due-at epoch milliseconds.
- `gamelan:{tasks}:delayed:payload` — hash from delayed-record ID to the exact serialized task payload.

All keys used by one Lua script must share the `{tasks}` hash tag. A key-prefix/version migration is required; do not silently switch existing production keys.

## Delayed record identity and payload

A defer operation creates a fresh delayed-record ID. Use a server-generated UUID supplied by the Java caller, or a Redis-generated monotonically increasing identifier if one can be produced atomically without introducing a cross-slot key. Do not use the original stream ID as the only identity because a task may be deferred repeatedly and delayed records may coexist during retries.

The payload value is the exact UTF-8 serialization produced by the same codec used by the Redis stream datasource. The protocol must not parse or reconstruct task JSON in Lua. The payload already contains the incremented delivery attempt, defer count, first-seen timestamp, and last defer reason from `TaskQueueMetadata.deferredTask`.

## Atomic defer script

Inputs:

- ready stream, fencing hash, delayed sorted set, delayed payload hash;
- consumer group, original stream entry ID, expected consumer, expected fencing token;
- due-at epoch milliseconds, delayed-record ID, serialized payload.

The script performs, in order:

1. Read the exact PEL entry with `XPENDING`.
2. Reject if the entry is absent or its current consumer differs from the expected consumer.
3. Read the fencing hash field and compare the token as an exact decimal string (never convert 64-bit fencing tokens to Lua numbers).
4. Store the serialized payload under the delayed-record ID.
5. Add the delayed-record ID to the sorted set with the due-at score.
6. Acknowledge the original stream entry.
7. Remove the original entry's fencing hash field.
8. Return success.

All operations execute in one Redis script. If validation fails, no delayed record is created and the original entry remains pending. Avoid a Java-side check-then-act fallback.

Because Redis scripts are atomic with respect to other commands, the payload/index writes and original acknowledgement are observed as one state transition. The script should still order writes before acknowledgement and should have explicit defensive cleanup if an unexpected command result occurs.

## Due-work promotion

Each queue poll cycle should first promote a bounded number of due records, then read ready stream entries.

The promotion script:

1. Reads up to the configured batch size from the delayed sorted set where score is less than or equal to the supplied current epoch milliseconds.
2. For each selected ID, reads the payload hash field.
3. If the payload exists, appends a new ready-stream entry with the existing `payload` field.
4. Removes the delayed index member and payload hash field.
5. Returns the number of promoted records.

Promotion is atomic. A crash cannot leave a record both scheduled and promoted, or neither scheduled nor promoted. Missing payload fields should be removed from the index and counted as an observable corruption diagnostic; they must not block later due records.

The Java poller must use a bounded batch and continue to read ready work even if there are no due records. Promotion failures should be surfaced as queue-stream failures and retried by the existing supervised consume loop; do not silently discard due work.

## Time and clock behavior

- Store due-at as Unix epoch milliseconds.
- Compute due-at once in Java using an injected clock where available; avoid using a different wall clock for multiple calculations in one operation.
- A clock moving backwards delays promotion but does not make a task execute early.
- A clock moving forwards may make tasks due earlier than intended; deployments should monitor clock synchronization.
- Validate overflow and negative durations before computing due-at. A null or negative delay is normalized to zero, consistent with the current queue contract.

## Fencing and retry semantics

- Fencing token validation remains exact and atomic with the delayed scheduling operation.
- The delayed record is not itself a PEL delivery and has no active fencing token.
- Promotion creates a new stream entry. Its next delivery receives a fresh fencing token from the existing allocation script.
- A delayed task that is promoted and then reclaimed follows the normal token progression for that new stream entry.
- The delayed payload must preserve queue metadata so delivery-attempt accounting remains monotonic across deferrals.
- `supportsFencingTokens()` remains true only if enqueue, token allocation, acknowledge, renew, and defer all preserve the complete ownership protocol.

## Operational controls and observability

Add configuration with conservative defaults:

- `gamelan.task-queue.redis.delayed-promotion-batch-size`
- `gamelan.task-queue.redis.delayed-promotion-interval` (if promotion is not performed on every poll)
- `gamelan.task-queue.redis.delayed-key-prefix` only if key migration/versioning is explicitly supported.

Expose metrics:

- delayed records currently indexed;
- records promoted per poll;
- promotion latency (promoted-at minus due-at);
- missing delayed payload count;
- defer validation rejections;
- promotion script failures.

The queue stats API should distinguish ready, pending/leased, and delayed counts. Do not report delayed records as immediately available.

## Retention and cleanup

- A successful promotion removes both delayed index and payload hash entries.
- A successful acknowledgement removes the ready entry's fencing field.
- Stream trimming must not be allowed to delete pending entries or leave unbounded fencing metadata. Define a retention policy before enabling trimming.
- Add a bounded orphan-reconciliation job only if it can safely distinguish stale records from in-flight transitions; never delete a delayed payload based only on age.

## Required integration tests

Run the production Lua resources against Redis 7.4 (and the supported minimum Redis version):

1. Defer schedules payload and acknowledges the original entry atomically.
2. Stale consumer/token cannot create a delayed record or acknowledge the original.
3. A defer delay longer than the reclaim timeout does not hold a PEL entry.
4. A not-yet-due record is not promoted.
5. A due record is promoted exactly once across repeated promotion calls.
6. Multiple due records are promoted in bounded batches and in due-time order.
7. Missing payload is cleaned up and reported without blocking other records.
8. Process restart between defer and promotion preserves the delayed record.
9. Process restart during promotion cannot duplicate or lose a record.
10. Repeated defer creates independent delayed IDs and preserves delivery/defer metadata.
11. UTF-8 codec payload round-trips without Lua parsing or rewriting.
12. Concurrent defer and promotion calls preserve index/payload consistency.

## Rollout plan

1. Add the protocol and key-layout migration design.
2. Implement standalone Redis integration tests for the new scripts before wiring the poller.
3. Add a versioned key configuration and explicit migration/dual-read plan; do not change existing production keys in place.
4. Implement atomic defer-to-delayed-store and due promotion.
5. Add metrics and delayed-aware queue stats.
6. Enable the new path behind an explicit configuration flag.
7. Run mixed-version and restart tests; then make it the default in a major/minor release with documented migration.
8. Keep the old immediate-delay behavior only as a temporary compatibility mode with a documented maximum delay.

## Important deployment constraint

The existing fencing scripts already touch the stream and fencing hash in a single Lua invocation. Since the current key names do not share a Redis Cluster hash tag, the adapter must not claim Redis Cluster compatibility until a versioned same-slot key layout is implemented and tested. The delayed protocol must not compound this issue by adding more cross-slot keys.
