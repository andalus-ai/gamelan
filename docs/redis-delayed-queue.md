# Redis durable delayed task queue

The Redis Streams adapter supports an opt-in durable delayed queue. It stores deferred task payloads in a Redis hash and their due times in a sorted set. A bounded Lua promotion script moves due records to the ready stream atomically.

## Enablement

Keep the feature disabled unless the Redis adapter is selected and the queue uses the V2 keyspace:

```properties
gamelan.scheduler.mode=redis
gamelan.task-queue.redis.keyspace.version=v2
gamelan.task-queue.redis.delayed.enabled=true
gamelan.task-queue.redis.delayed.promotion-interval=250ms
gamelan.task-queue.redis.delayed.promotion-batch-size=100
```

The default for `gamelan.task-queue.redis.delayed.enabled` is `false`. V1 keys remain unchanged and do not support durable delayed records. Enabling the feature with V1 fails during startup rather than silently falling back to blocking delays.

## Runtime behavior

- A fenced defer validates the current Redis consumer and fencing token, stores the exact serialized task payload, records its due time, acknowledges the original stream entry, and clears its fencing state in one Lua operation.
- The promoter polls on a dedicated daemon scheduler and submits a bounded batch to Redis. It does not occupy a TaskWorker slot while waiting for the due time. Shutdown stops the scheduler and cancels the active Mutiny subscription; a Redis script already accepted by the server may still finish atomically.
- Promotion is atomic within Redis. Multiple runtime instances may poll the same queue safely; the Lua script serializes promotion and removes each due index/payload pair once.
- The default interval and batch size are 250 ms and 100 records. Batch sizes are constrained to 1..10000.
- Missing payloads are removed from the delayed index and counted in the promotion result so one corrupt record does not block later due records.

## Operational constraints

- Use V2 only after planning the keyspace migration; V1 and V2 do not dual-read or dual-write.
- V2 keys share a Redis Cluster hash tag, but this feature does not by itself certify a Redis Cluster deployment. Cluster behavior still requires cluster integration testing.
- Keep Redis persistence and backup policies appropriate for the durability requirements of the queue.
- Fencing protects queue ownership, not downstream side effects. Executors must still use idempotency keys or their own fencing where duplicate external effects are unsafe.
- Micrometer exposes aggregate counters `gamelan.redis.delayed.promoted`, `gamelan.redis.delayed.missing.payloads`, and `gamelan.redis.delayed.promotion.failures`, plus the `gamelan.redis.delayed.promotion.duration` timer. Metrics intentionally omit queue/tenant tags to avoid unbounded cardinality. The Redis Lua integration suite verifies recovery when promoter clients are recreated and concurrent promotion without duplicates. Full Quarkus process/container restart tests with the production promoter lifecycle and Redis Cluster integration remain follow-up hardening work.
