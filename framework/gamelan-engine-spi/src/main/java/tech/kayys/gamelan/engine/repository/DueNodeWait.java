package tech.kayys.gamelan.engine.repository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import tech.kayys.gamelan.engine.node.NodeExecution;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * A persisted waiting-node deadline discovered by a repository scan.
 *
 * <p>This is a candidate, not a lease or a claim. Consumers must re-load the
 * run and perform expiration under the same aggregate lock used by signals.</p>
 */
public record DueNodeWait(
        TenantId tenantId,
        WorkflowRunId runId,
        NodeId nodeId,
        int attempt,
        Instant deadlineAt) {

    public DueNodeWait {
        Objects.requireNonNull(tenantId, "TenantId cannot be null");
        Objects.requireNonNull(runId, "WorkflowRunId cannot be null");
        Objects.requireNonNull(nodeId, "NodeId cannot be null");
        Objects.requireNonNull(deadlineAt, "Deadline cannot be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("Attempt must be positive");
        }
    }

    public static List<DueNodeWait> fromSnapshots(
            TenantId tenantId,
            WorkflowRunId runId,
            Map<?, NodeExecutionSnapshot> snapshots,
            Instant now) {
        Objects.requireNonNull(now, "Current time cannot be null");
        if (snapshots == null || snapshots.isEmpty()) {
            return List.of();
        }

        List<DueNodeWait> due = new ArrayList<>();
        for (NodeExecutionSnapshot snapshot : snapshots.values()) {
            if (snapshot == null
                    || !"WAITING".equals(snapshot.status())
                    || snapshot.waitDeadlineAt() == null
                    || snapshot.waitDeadlineAt().isAfter(now)) {
                continue;
            }
            due.add(new DueNodeWait(
                    tenantId,
                    runId,
                    NodeId.of(snapshot.nodeId()),
                    snapshot.attempt(),
                    snapshot.waitDeadlineAt()));
        }
        due.sort(Comparator.comparing(wait -> wait.nodeId().value()));
        return List.copyOf(due);
    }
    /**
     * Discovers due waits directly from the live aggregate representation.
     * The returned values remain advisory; callers must revalidate under the run lock.
     */
    public static List<DueNodeWait> fromExecutions(
            TenantId tenantId,
            WorkflowRunId runId,
            Map<NodeId, NodeExecution> executions,
            Instant now) {
        Objects.requireNonNull(now, "Current time cannot be null");
        if (executions == null || executions.isEmpty()) {
            return List.of();
        }

        List<DueNodeWait> due = new ArrayList<>();
        for (NodeExecution execution : executions.values()) {
            if (execution == null
                    || execution.getStatus() != NodeExecutionStatus.WAITING
                    || execution.getWaitDeadlineAt() == null
                    || execution.getWaitDeadlineAt().isAfter(now)) {
                continue;
            }
            due.add(new DueNodeWait(
                    tenantId,
                    runId,
                    execution.getNodeId(),
                    execution.getAttempt(),
                    execution.getWaitDeadlineAt()));
        }
        due.sort(Comparator.comparing(wait -> wait.nodeId().value()));
        return List.copyOf(due);
    }

}
