package tech.kayys.gamelan.engine.executor.ownership;

import java.time.Instant;
import java.util.Optional;

import io.smallrye.mutiny.Uni;

/**
 * Persistence-neutral contract for executor ownership.
 *
 * <p>Implementations must provide atomic claim semantics across concurrent
 * callers and across all application instances sharing the same store. A
 * process-local lock is not sufficient for a distributed deployment.</p>
 */
public interface ExecutorOwnershipRepository {

    /**
     * Atomically claims an unowned executor ID, or returns the existing
     * ownership when the same stable workload owner already holds it with the same normalized executor type.
     *
     * <p>An existing binding owned by another workload (including a revoked
     * binding retained for audit) must never be overwritten or transferred.
     * Implementations should enforce a unique constraint on executor ID and
     * use a transaction or equivalent compare-and-set operation.</p>
     */
    Uni<OwnershipClaimResult> claim(ExecutorOwnership requestedOwnership);

    /**
     * Finds the current ownership record, including revoked records so callers
     * can distinguish a retained ID from an unclaimed ID internally.
     */
    Uni<Optional<ExecutorOwnership>> findByExecutorId(String executorId);

    /**
     * Revokes an active binding only when its complete stable owner identity
     * matches. Must be atomic. Repeated revocation by that same owner must not
     * reactivate or transfer the binding; implementations may report whether
     * this call performed the state transition.
     */
    Uni<Boolean> revoke(String executorId, ExecutorWorkloadIdentity owner, Instant revokedAt);
}
