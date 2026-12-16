package tech.kayys.gamelan.engine.node;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.execution.ExecutionContext;
import tech.kayys.gamelan.engine.execution.ExecutionError;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.run.WaitInfo;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * 🔒 Structured execution result.
 * Error as data, not exceptions.
 */
public interface NodeExecutionResult {

    // Record-style accessors (to match DefaultNodeExecutionResult record)
    default WorkflowRunId runId() {
        return null;
    }

    default NodeId nodeId() {
        return null;
    }

    default int attempt() {
        return 0;
    }

    default NodeExecutionStatus status() {
        return getStatus();
    }

    default Map<String, Object> output() {
        return null;
    }

    default ErrorInfo error() {
        return null;
    }

    default ExecutionToken executionToken() {
        return null;
    }

    /**
     * How long a {@code WAITING} result is willing to wait for the signal that finishes the node, or {@code null} for no limit. The engine
     * turns it into the node's persisted wait deadline, so it survives a restart. Ignored for any other status. The default reads the
     * timeout of {@link #getWaitInfo()}.
     */
    default Duration waitTimeout() {
        WaitInfo info = getWaitInfo();
        return info == null ? null : info.getTimeout();
    }

    // Legacy interface methods
    NodeExecutionStatus getStatus();

    String getNodeId();

    Instant getExecutedAt();

    Duration getDuration();

    ExecutionContext getUpdatedContext();

    ExecutionError getError();

    WaitInfo getWaitInfo();

    Map<String, Object> getMetadata();
}
