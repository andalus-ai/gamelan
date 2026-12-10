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
