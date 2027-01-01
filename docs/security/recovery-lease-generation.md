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

## Remaining fencing boundary

This change prevents stale handles from renewing or releasing a newer lease generation. The recovery service also checks/renews the lease between runs. It does **not yet propagate the fencing token into every workflow-run mutation transaction**. A recovery operation already in flight when its lease expires can still reach a per-run repository lock; the run repository's own locking and transition checks remain the immediate protection. End-to-end stale-worker fencing requires a follow-up that validates the lease generation at the authoritative run-mutation boundary. Do not describe this change alone as complete distributed recovery fencing.

## Verification

Adapter tests cover monotonic generations, same-owner renewal through compare-and-set, stale renewal rejection, conditional release, and generation retention after release. PostgreSQL SQL assertions are not a substitute for Testcontainers concurrency/upgrade tests. CI and database-backed verification are still required before production qualification.
