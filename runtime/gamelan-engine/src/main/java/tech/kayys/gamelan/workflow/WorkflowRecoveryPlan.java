package tech.kayys.gamelan.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.workflow.WorkflowReplayConsistencyChecker;

public record WorkflowRecoveryPlan(
        List<NodeId> dueRetryNodes,
        List<RetryWakeup> retryWakeups,
        List<StaleNodeExecution> staleExecutions,
        WorkflowReplayConsistencyChecker.Report replayConsistency,
        List<ExpiredNodeWait> expiredWaits) {

    public WorkflowRecoveryPlan(
            List<NodeId> dueRetryNodes,
            List<RetryWakeup> retryWakeups,
            List<StaleNodeExecution> staleExecutions,
            WorkflowReplayConsistencyChecker.Report replayConsistency) {
        this(dueRetryNodes, retryWakeups, staleExecutions, replayConsistency, List.of());
    }

    public WorkflowRecoveryPlan(
            List<NodeId> dueRetryNodes,
            List<RetryWakeup> retryWakeups,
            List<StaleNodeExecution> staleExecutions) {
        this(dueRetryNodes, retryWakeups, staleExecutions, null);
    }

    public WorkflowRecoveryPlan {
        dueRetryNodes = dueRetryNodes != null ? List.copyOf(dueRetryNodes) : List.of();
        retryWakeups = retryWakeups != null ? List.copyOf(retryWakeups) : List.of();
        staleExecutions = staleExecutions != null ? List.copyOf(staleExecutions) : List.of();
        expiredWaits = expiredWaits != null ? List.copyOf(expiredWaits) : List.of();
    }

    public static WorkflowRecoveryPlan empty() {
        return new WorkflowRecoveryPlan(List.of(), List.of(), List.of(), null);
    }

    public boolean hasWork() {
        return hasReplayConsistencyBlock() || !dueRetryNodes.isEmpty() || !retryWakeups.isEmpty()
                || !staleExecutions.isEmpty() || !expiredWaits.isEmpty();
    }

    public boolean hasReplayConsistencyBlock() {
        return replayConsistency != null && !replayConsistency.consistent();
    }

    public boolean hasReplayDrift() {
        return replayConsistency != null && replayConsistency.drift();
    }

    public boolean hasReplayUnavailable() {
        return replayConsistency != null && replayConsistency.unavailable();
    }

    public record RetryWakeup(
            NodeId nodeId,
            int attempt,
            Instant retryAt) {
    }

    /** A node wait whose persisted deadline has elapsed; revalidated under the run lock before it is expired. */
    public record ExpiredNodeWait(
            NodeId nodeId,
            int attempt,
            Instant deadlineAt) {
    }

    public record StaleNodeExecution(
            NodeId nodeId,
            int attempt,
            Instant startedAt,
            Instant deadline,
            Duration timeout,
            Duration grace) {
    }
}
