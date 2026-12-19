package tech.kayys.gamelan.engine.executor.ownership;

import java.time.Instant;
import java.util.Objects;

/**
 * Durable binding between one executor ID and the workload that registered it.
 *
 * <p>Ownership is intentionally separate from mutable executor endpoint,
 * health, capacity, and metadata.</p>
 */
public record ExecutorOwnership(
        String executorId,
        String issuer,
        String subject,
        String tenantId,
        String releaseId,
        String workloadId,
        String executorType,
        Instant createdAt,
        Instant updatedAt,
        Status status,
        long version) {

    public ExecutorOwnership {
        executorId = requireText(executorId, "executorId");
        issuer = requireText(issuer, "issuer");
        subject = requireText(subject, "subject");
        tenantId = requireText(tenantId, "tenantId");
        releaseId = requireText(releaseId, "releaseId");
        workloadId = requireText(workloadId, "workloadId");
        executorType = requireText(executorType, "executorType").toLowerCase(java.util.Locale.ROOT);
        Objects.requireNonNull(createdAt, "createdAt cannot be null");
        Objects.requireNonNull(updatedAt, "updatedAt cannot be null");
        Objects.requireNonNull(status, "status cannot be null");
        if (updatedAt.isBefore(createdAt)) {
            throw new IllegalArgumentException("updatedAt cannot be before createdAt");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version cannot be negative");
        }
    }

    public static ExecutorOwnership active(
            String executorId,
            String executorType,
            ExecutorWorkloadIdentity owner,
            Instant now) {
        Objects.requireNonNull(owner, "owner cannot be null");
        Objects.requireNonNull(now, "now cannot be null");
        return new ExecutorOwnership(
                executorId,
                owner.issuer(),
                owner.subject(),
                owner.tenantId(),
                owner.releaseId(),
                owner.workloadId(),
                executorType,
                now,
                now,
                Status.ACTIVE,
                0);
    }

    public boolean isOwnedBy(ExecutorWorkloadIdentity identity) {
        return identity != null
                && issuer.equals(identity.issuer())
                && subject.equals(identity.subject())
                && tenantId.equals(identity.tenantId())
                && releaseId.equals(identity.releaseId())
                && workloadId.equals(identity.workloadId());
    }

    public ExecutorOwnership revoke(Instant now) {
        Objects.requireNonNull(now, "now cannot be null");
        if (status == Status.REVOKED) {
            return this;
        }
        if (now.isBefore(updatedAt)) {
            throw new IllegalArgumentException("revocation time cannot be before updatedAt");
        }
        return new ExecutorOwnership(
                executorId, issuer, subject, tenantId, releaseId, workloadId,
                executorType, createdAt, now, Status.REVOKED, version + 1);
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value.trim();
    }

    public enum Status {
        ACTIVE,
        REVOKED
    }
}
