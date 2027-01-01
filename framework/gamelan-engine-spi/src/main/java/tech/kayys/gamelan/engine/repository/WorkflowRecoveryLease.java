package tech.kayys.gamelan.engine.repository;

import java.time.Instant;
import java.util.Objects;

public record WorkflowRecoveryLease(
        String leaseName,
        String ownerId,
        Instant acquiredAt,
        Instant expiresAt,
        boolean acquired,
        long fencingToken) {

    /**
     * Source-compatible constructor for callers compiled against the original lease shape.
     * Adapter-issued leases use a positive fencing token.
     */
    public WorkflowRecoveryLease(
            String leaseName,
            String ownerId,
            Instant acquiredAt,
            Instant expiresAt,
            boolean acquired) {
        this(leaseName, ownerId, acquiredAt, expiresAt, acquired, 0L);
    }

    public WorkflowRecoveryLease {
        leaseName = requireText(leaseName, "leaseName");
        ownerId = ownerId != null && !ownerId.isBlank() ? ownerId.trim() : "";
        if (fencingToken < 0) {
            throw new IllegalArgumentException("fencingToken cannot be negative");
        }
        if (acquired) {
            acquiredAt = Objects.requireNonNull(acquiredAt, "acquiredAt cannot be null for acquired leases");
            expiresAt = Objects.requireNonNull(expiresAt, "expiresAt cannot be null for acquired leases");
        }
    }

    public static WorkflowRecoveryLease acquired(
            String leaseName,
            String ownerId,
            Instant acquiredAt,
            Instant expiresAt) {
        return acquired(leaseName, ownerId, acquiredAt, expiresAt, 0L);
    }

    public static WorkflowRecoveryLease acquired(
            String leaseName,
            String ownerId,
            Instant acquiredAt,
            Instant expiresAt,
            long fencingToken) {
        return new WorkflowRecoveryLease(leaseName, ownerId, acquiredAt, expiresAt, true, fencingToken);
    }

    public static WorkflowRecoveryLease notAcquired(String leaseName, String ownerId) {
        return new WorkflowRecoveryLease(leaseName, ownerId, null, null, false, 0L);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value.trim();
    }
}
