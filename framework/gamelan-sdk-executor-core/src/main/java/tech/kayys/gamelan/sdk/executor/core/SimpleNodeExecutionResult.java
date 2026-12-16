package tech.kayys.gamelan.sdk.executor.core;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import tech.kayys.gamelan.engine.execution.ExecutionContext;
import tech.kayys.gamelan.engine.execution.ExecutionError;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.payload.ExecutionPayloads;
import tech.kayys.gamelan.engine.node.NodeExecutionResults;
import tech.kayys.gamelan.engine.run.WaitInfo;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Simple implementation of NodeExecutionResult for executor SDK
 */
public record SimpleNodeExecutionResult(
        WorkflowRunId runId,
        NodeId nodeId,
        int attempt,
        NodeExecutionStatus status,
        Map<String, Object> output,
        ErrorInfo error,
        ExecutionToken executionToken,
        Instant executedAt,
        Duration duration,
        ExecutionContext updatedContext,
        WaitInfo waitInfo,
        Map<String, Object> metadata) implements NodeExecutionResult {

    public SimpleNodeExecutionResult {
        NodeExecutionResults.validateIdentity(runId, nodeId, attempt, status, executionToken);
        NodeExecutionResults.validateResultSemantics(status, error, "NodeExecutionResult");
        output = ExecutionPayloads.immutableMap(output);
        metadata = ExecutionPayloads.immutableMap(metadata);
    }

    @Override
    public NodeExecutionStatus getStatus() {
        return status;
    }

    @Override
    public String getNodeId() {
        return nodeId != null ? nodeId.value() : null;
    }

    @Override
    public Instant getExecutedAt() {
        return executedAt;
    }

    @Override
    public Duration getDuration() {
        return duration;
    }

    @Override
    public ExecutionContext getUpdatedContext() {
        return updatedContext;
    }

    @Override
    public ExecutionError getError() {
        if (error == null) {
            return null;
        }
        return new ExecutionError() {
            @Override
            public String getCode() {
                return error.code();
            }

            @Override
            public Category getCategory() {
                return Category.SYSTEM;
            }

            @Override
            public String getMessage() {
                return error.message();
            }

            @Override
            public boolean isRetriable() {
                return false;
            }

            @Override
            public String getCompensationHint() {
                return null;
            }

            @Override
            public Map<String, Object> getDetails() {
                return error.context();
            }
        };
    }

    @Override
    public WaitInfo getWaitInfo() {
        return waitInfo;
    }

    @Override
    public Map<String, Object> getMetadata() {
        return metadata;
    }

    /**
     * Create a failure result
     */
    public static NodeExecutionResult failure(
            WorkflowRunId runId,
            NodeId nodeId,
            int attempt,
            ErrorInfo error,
            ExecutionToken token) {
        return new SimpleNodeExecutionResult(
                runId,
                nodeId,
                attempt,
                NodeExecutionStatus.FAILED,
                Map.of(),
                error,
                token,
                Instant.now(),
                Duration.ZERO,
                null,
                null,
                Map.of());
    }

    /**
     * Create a waiting result: the executor started the node and now waits for something outside the engine (a person, a timer, a
     * message). Only this node waits; a signal that targets it finishes it and carries its output.
     */
    public static NodeExecutionResult waiting(
            WorkflowRunId runId,
            NodeId nodeId,
            int attempt,
            ExecutionToken token) {
        return waiting(runId, nodeId, attempt, token, null);
    }

    /**
     * Like {@link #waiting(WorkflowRunId, NodeId, int, ExecutionToken)}, but the wait ends in failure ({@code NODE_WAIT_TIMEOUT}, subject to the node's
     * retry policy) if no signal finishes the node within {@code timeout}. The engine persists the deadline, so it survives a restart. A {@code null},
     * zero or negative timeout means no limit.
     */
    public static NodeExecutionResult waiting(
            WorkflowRunId runId,
            NodeId nodeId,
            int attempt,
            ExecutionToken token,
            Duration timeout) {
        Duration limit = timeout != null && !timeout.isZero() && !timeout.isNegative() ? timeout : null;
        WaitInfo info = limit == null ? null
                : new WaitInfo(null, WaitInfo.WaitType.CUSTOM, nodeId.value(), null, null, limit, null, null);
        return new SimpleNodeExecutionResult(
                runId,
                nodeId,
                attempt,
                NodeExecutionStatus.WAITING,
                Map.of(),
                null,
                token,
                Instant.now(),
                Duration.ZERO,
                null,
                info,
                Map.of());
    }

    /**
     * Create a success result
     */
    public static NodeExecutionResult success(
            WorkflowRunId runId,
            NodeId nodeId,
            int attempt,
            Map<String, Object> output,
            ExecutionToken token,
            Duration duration) {
        return new SimpleNodeExecutionResult(
                runId,
                nodeId,
                attempt,
                NodeExecutionStatus.COMPLETED,
                output,
                null,
                token,
                Instant.now(),
                duration,
                null,
                null,
                Map.of());
    }
}
