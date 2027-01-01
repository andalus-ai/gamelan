package tech.kayys.gamelan.engine.repository;

import java.time.Duration;
import java.time.Instant;

import io.smallrye.mutiny.Uni;

public interface WorkflowRecoveryLeaseRepository {

    Uni<WorkflowRecoveryLease> tryAcquireRecoveryLease(
            String leaseName,
            String ownerId,
            Duration ttl,
            Instant now);

    /**
     * Renews only the exact acquired lease generation. Implementations that cannot
     * compare the fencing token must fail closed rather than falling back to owner ID.
     */
    default Uni<WorkflowRecoveryLease> renewRecoveryLease(
            WorkflowRecoveryLease lease,
            Duration ttl,
            Instant now) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                "This recovery lease repository does not support generation-safe renewal"));
    }

    Uni<Void> releaseRecoveryLease(WorkflowRecoveryLease lease);
}
