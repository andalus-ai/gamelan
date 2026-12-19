package tech.kayys.gamelan.engine.executor.ownership;

import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Verified, immutable identity of a deployed executor workload.
 *
 * <p>This is a domain value, not a JWT parser. Runtime adapters must construct
 * it only from claims accepted by the configured authentication boundary.</p>
 */
public record ExecutorWorkloadIdentity(
        String issuer,
        String subject,
        String tenantId,
        String releaseId,
        String workloadId,
        Set<String> allowedExecutorTypes,
        boolean registrationAllowed) {

    public ExecutorWorkloadIdentity {
        issuer = requireText(issuer, "issuer");
        subject = requireText(subject, "subject");
        tenantId = requireText(tenantId, "tenantId");
        releaseId = requireText(releaseId, "releaseId");
        workloadId = requireText(workloadId, "workloadId");
        Objects.requireNonNull(allowedExecutorTypes, "allowedExecutorTypes cannot be null");
        allowedExecutorTypes = allowedExecutorTypes.stream()
                .map(type -> normalizeType(type))
                .collect(Collectors.toUnmodifiableSet());
        if (allowedExecutorTypes.isEmpty()) {
            throw new IllegalArgumentException("allowedExecutorTypes cannot be empty");
        }
    }

    public boolean allowsExecutorType(String executorType) {
        return executorType != null && allowedExecutorTypes.contains(normalizeType(executorType));
    }

    /**
     * Compares the stable owner identity. Token permissions are deliberately
     * excluded because they may change as credentials are rotated.
     */
    public boolean sameOwner(ExecutorWorkloadIdentity other) {
        return other != null
                && issuer.equals(other.issuer)
                && subject.equals(other.subject)
                && tenantId.equals(other.tenantId)
                && releaseId.equals(other.releaseId)
                && workloadId.equals(other.workloadId);
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value.trim();
    }

    private static String normalizeType(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("executor type cannot be null or blank");
        }
        return value.trim().toLowerCase(Locale.ROOT);
    }
}
