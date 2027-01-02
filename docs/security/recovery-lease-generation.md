# Recovery lease generation safety

## Lease identity

A recovery lease is identified by the tuple `(lease_name, owner_id, fencing_token)`, not by owner ID alone.

- A successful acquisition creates a positive fencing token. Re-acquisition after expiry increments the persisted token.
- A live lease cannot be reacquired by the same owner ID. Renewal must present the exact acquired lease handle.
- Renewal is a compare-and-set operation over lease name, owner ID, and fencing token, and it is rejected after expiry. A successful renewal increments the token and returns the new handle.
- Release is conditional on the same three identity fields. It expires the row/file but deliberately retains it so the next generation can increment the token rather than resetting it.
- File records written before the token field existed deserialize with token zero; the next successful acquisition advances that value to one.
- PostgreSQL standalone and distributed runtimes apply Flyway V16 to add the non-negative token column.

## Deployment and compatibility

Apply V16 and deploy the generation-aware application as a coordinated upgrade. Do not run old and new application versions concurrently during this migration: an old instance can still release by owner ID alone and may invalidate a newer lease generation. Keep the lease row (or file) intact; deleting it manually resets the persisted generation counter.

Configure a distinct, stable `gamelan.recovery.distributed-lease.owner-id` per engine instance, or allow the instance-specific fallback. Do not configure the same owner ID for multiple concurrently running engines.

## Authoritative run-mutation fencing

Recovery now passes the current lease handle into the workflow-run repository for every per-run mutation. The PostgreSQL adapters validate and lock the exact, unexpired lease row with `SELECT ... FOR UPDATE` in the same Hibernate Reactive transaction that locks and mutates the workflow run. Acquisition, renewal, and release therefore cannot install a newer generation while an already-authorized mutation transaction is in progress.

The file adapter holds the same OS file lock used by lease acquisition, renewal, and release for the full duration of the locked run action. This serializes a guarded mutation against generation replacement when the file store is shared on a filesystem that honors OS file locks.

Repositories that cannot provide this atomic guard fail closed through the SPI default rather than silently executing an un-fenced recovery mutation. Direct/manual calls to `recoverRun(run)` without a distributed lease retain their existing behavior; scheduled distributed recovery uses the guarded path.

## Verification

Adapter tests cover monotonic generations, same-owner renewal through compare-and-set, stale renewal rejection, conditional release, and generation retention after release. PostgreSQL SQL assertions are not a substitute for Testcontainers concurrency/upgrade tests. CI and database-backed verification are still required before production qualification.
