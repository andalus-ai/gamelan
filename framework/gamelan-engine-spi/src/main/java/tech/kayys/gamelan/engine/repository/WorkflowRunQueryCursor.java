package tech.kayys.gamelan.engine.repository;

import java.time.Instant;
import java.util.Objects;

/**
 * Exclusive keyset position for general workflow-run queries.
 *
 * <p>The tuple is ordered by {@code createdAt DESC, runId DESC}. The run ID is
 * a deterministic tie-breaker for runs with equal creation timestamps; it is
 * not treated as a chronological identifier.</p>
 *
 * <p>Tenant and query filters are deliberately not carried by this value.
 * Callers must continue to authorize the tenant and apply the same filters
 * independently on every page.</p>
 */
public record WorkflowRunQueryCursor(Instant afterCreatedAt, String afterRunId) {

    public WorkflowRunQueryCursor {
        Objects.requireNonNull(afterCreatedAt, "afterCreatedAt cannot be null");
        if (afterRunId == null || afterRunId.isBlank()) {
            throw new IllegalArgumentException("afterRunId cannot be blank");
        }
        afterRunId = afterRunId.trim();
    }
}
