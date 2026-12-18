package tech.kayys.gamelan.engine.impl;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.ExecutionEventTypes;
import tech.kayys.gamelan.engine.execution.ExecutionHistoryRepository;
import tech.kayys.gamelan.engine.node.NodeExecution;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.signal.Signal;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Commits accepted workflow signals in an audit-first order.
 */
@ApplicationScoped
public class WorkflowSignalCommitService {

    @Inject
    WorkflowRunRepository runRepository;

    @Inject
    ExecutionHistoryRepository historyRepository;

    public WorkflowSignalCommitService() {
    }

    WorkflowSignalCommitService(
            WorkflowRunRepository runRepository,
            ExecutionHistoryRepository historyRepository) {
        this.runRepository = Objects.requireNonNull(runRepository, "runRepository");
        this.historyRepository = Objects.requireNonNull(historyRepository, "historyRepository");
    }

    public Uni<Void> commitAcceptedSignal(
            WorkflowRun run,
            WorkflowRunId runId,
            TenantId tenantId,
            Signal signal,
            String idempotencyKey,
            Map<String, Object> metadata) {
        WorkflowRun safeRun = Objects.requireNonNull(run, "run");
        WorkflowRunId safeRunId = Objects.requireNonNull(runId, "runId");
        TenantId safeTenantId = Objects.requireNonNull(tenantId, "tenantId");
        Signal safeSignal = Objects.requireNonNull(signal, "signal");
        String safeIdempotencyKey = Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Map<String, Object> metadataSnapshot = metadata != null
                ? new HashMap<>(metadata)
                : new HashMap<>();

        // a signal that finishes a waiting node is the only record of that node ending, so it gets a history entry like any other result
        NodeId target = safeSignal.targetNodeId();
        boolean targetWasWaiting = target != null && statusOf(safeRun, target) == NodeExecutionStatus.WAITING;

        return historyRepository.appendSignalReceivedAudit(
                safeRunId,
                safeTenantId,
                safeIdempotencyKey,
                safeSignal.name(),
                metadataSnapshot)
                .chain(() -> {
                    boolean mutated = safeRun.applySignal(safeSignal);
                    if (!mutated) {
                        return Uni.createFrom().voidItem();
                    }
                    Uni<Void> updated = runRepository.update(safeRun).replaceWithVoid();
                    if (targetWasWaiting && statusOf(safeRun, target) == NodeExecutionStatus.COMPLETED) {
                        return updated.chain(() -> appendNodeCompletedBySignal(safeRun, safeRunId, safeTenantId, safeSignal, target));
                    }
                    return updated;
                })
                .chain(() -> historyRepository.markExternalSignalProcessed(
                        safeRunId,
                        safeTenantId,
                        safeIdempotencyKey))
                .replaceWithVoid();
    }

    private static NodeExecutionStatus statusOf(WorkflowRun run, NodeId nodeId) {
        NodeExecution execution = run.getAllNodeExecutions().get(nodeId);
        return execution == null ? null : execution.getStatus();
    }

    private Uni<Void> appendNodeCompletedBySignal(
            WorkflowRun run,
            WorkflowRunId runId,
            TenantId tenantId,
            Signal signal,
            NodeId nodeId) {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("nodeId", nodeId.value());
        metadata.put("attempt", run.getAllNodeExecutions().get(nodeId).getAttempt());
        metadata.put("success", true);
        metadata.put("status", NodeExecutionStatus.COMPLETED.name());
        metadata.put("acceptance", "SIGNAL");
        metadata.put("signal", signal.name());
        return historyRepository.append(runId, tenantId, ExecutionEventTypes.NODE_COMPLETED, "Node completed by signal", metadata);
    }
}
