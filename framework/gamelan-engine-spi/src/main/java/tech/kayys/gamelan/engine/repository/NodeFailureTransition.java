package tech.kayys.gamelan.engine.repository;

import java.util.Objects;

import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Immutable command for an idempotent node-failure persistence transition.
 *
 * <p>The persistence adapter must atomically arbitrate the operation key,
 * validate the expected node attempt, persist the resulting run state and
 * events, and enqueue any required retry/wakeup intent. This request is a
 * persistence boundary; it does not itself mutate a workflow aggregate.</p>
 *
 * <p>The key is opaque and must be supplied by a trusted caller. Adapters
 * must fingerprint the complete operation and reject reuse of a key with a
 * different target, attempt, error, or wakeup reason.</p>
 */
public record NodeFailureTransition(
        TenantId tenantId,
        WorkflowRunId runId,
        NodeId nodeId,
        int attempt,
        String idempotencyKey,
        ErrorInfo error,
        String wakeupReason) {

    public NodeFailureTransition {
        Objects.requireNonNull(tenantId, "TenantId cannot be null");
        Objects.requireNonNull(runId, "WorkflowRunId cannot be null");
        Objects.requireNonNull(nodeId, "NodeId cannot be null");
        Objects.requireNonNull(error, "ErrorInfo cannot be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("Attempt must be positive");
        }
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("Idempotency key cannot be blank");
        }
        if (wakeupReason == null || wakeupReason.isBlank()) {
            throw new IllegalArgumentException("Wakeup reason cannot be blank");
        }
    }
}
