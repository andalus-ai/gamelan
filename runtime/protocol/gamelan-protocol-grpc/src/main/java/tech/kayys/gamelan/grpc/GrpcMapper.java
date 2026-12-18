package tech.kayys.gamelan.grpc;

import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import tech.kayys.gamelan.engine.execution.ExecutionHistory;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeExecutionResults;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunSnapshot;
import tech.kayys.gamelan.grpc.v1.*;

/**
 * Maps between domain objects and Protocol Buffer messages
 */
@jakarta.enterprise.context.ApplicationScoped
public class GrpcMapper {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcMapper.class);

    @Inject
    com.fasterxml.jackson.databind.ObjectMapper objectMapper;

    // ==================== RUN RESPONSE MAPPING ====================

    public RunResponse toProtoRunResponse(WorkflowRun run) {

        WorkflowRunSnapshot snapshot = run.createSnapshot();

        RunResponse.Builder builder = RunResponse.newBuilder()
                .setRunId(snapshot.id().value())
                .setTenantId(snapshot.tenantId().value())
                .setWorkflowDefinitionId(snapshot.definitionId().value())
                .setStatus(toProtoRunStatus(snapshot.status()))
                .setCreatedAt(toProtoTimestamp(snapshot.createdAt()));

        if (snapshot.startedAt() != null) {
            builder.setStartedAt(toProtoTimestamp(snapshot.startedAt()));
        }

        if (snapshot.completedAt() != null) {
            builder.setCompletedAt(toProtoTimestamp(snapshot.completedAt()));

            long durationMs = java.time.Duration.between(
                    snapshot.startedAt(),
                    snapshot.completedAt()).toMillis();
            builder.setDurationMs(durationMs);
        }

        if (snapshot.variables() != null) {
            builder.setVariables(mapToStruct(snapshot.variables()));
        }

        snapshot.nodeExecutions().forEach((nodeId, exec) -> {
            builder.putNodeExecutions(
                    nodeId.value(),
                    toProtoNodeExecution(exec));
        });

        builder.addAllExecutionPath(snapshot.executionPath());

        return builder.build();
    }

    // ==================== NODE EXECUTION MAPPING ====================

    public NodeExecution toProtoNodeExecution(tech.kayys.gamelan.engine.node.NodeExecution exec) {

        NodeExecution.Builder builder = NodeExecution.newBuilder()
                .setNodeId(exec.getNodeId().value())
                .setStatus(exec.getStatus().name())
                .setAttempt(exec.getAttempt());

        if (exec.getOutput() != null && !exec.getOutput().isEmpty()) {
            builder.setOutput(mapToStruct(exec.getOutput()));
        }

        if (exec.getLastError() != null) {
            builder.setError(toProtoErrorInfo(exec.getLastError()));
        }

        return builder.build();
    }

    // ==================== ERROR INFO MAPPING ====================

    public ErrorInfo toProtoErrorInfo(tech.kayys.gamelan.engine.error.ErrorInfo error) {

        return ErrorInfo.newBuilder()
                .setCode(error.code())
                .setMessage(error.message())
                .setStackTrace(error.stackTrace())
                .setContext(mapToStruct(error.context()))
                .build();
    }

    // ==================== HISTORY MAPPING ====================

    public ExecutionHistoryResponse toProtoHistoryResponse(ExecutionHistory history) {

        ExecutionHistoryResponse.Builder builder = ExecutionHistoryResponse.newBuilder()
                .setRunId(history.getRunId().value())
                .setTotalEvents(history.getEvents().size());

        history.getEvents().forEach(event -> {
            builder.addEvents(toProtoExecutionEvent(event));
        });

        return builder.build();
    }

    public ExecutionEvent toProtoExecutionEvent(
            tech.kayys.gamelan.engine.execution.ExecutionHistory.ExecutionEventHistory event) {

        return ExecutionEvent.newBuilder()
                .setEventId(event.getEventId())
                .setEventType(event.getEventType().name())
                .setOccurredAt(toProtoTimestamp(event.getTimestamp()))
                .build();
    }

    // ==================== NODE RESULT MAPPING ====================

    public NodeExecutionResult toDomainNodeResult(TaskResult protoResult) {
        return NodeExecutionResults.fromExternal(
                protoResult.getRunId(),
                protoResult.getNodeId(),
                protoResult.getAttempt(),
                protoResult.getStatus().name(),
                structToMap(protoResult.getOutput()),
                protoResult.hasError() ? toDomainErrorInfo(protoResult.getError()) : null,
                protoResult.getExecutionToken(),
                protoResult.getTenantId(),
                Instant.now().plusSeconds(3600));
    }

    public ExecutionTask toProtoExecutionTask(String taskId, NodeExecutionTask task) {
        return toProtoExecutionTask(taskId, task, "", 0L);
    }

    /**
     * Maps a task together with queue ownership metadata. The queue fields are
     * deliberately separate from user context so application data cannot forge
     * or overwrite fencing identity.
     */
    public ExecutionTask toProtoExecutionTask(
            String taskId,
            NodeExecutionTask task,
            String queueLeaseId,
            long queueFencingToken) {
        if (queueFencingToken < 0) {
            throw new IllegalArgumentException("queueFencingToken cannot be negative");
        }
        Map<String, Object> context = task.context() != null ? task.context() : Map.of();
        Map<String, Object> configuration = task.nodeConfiguration();
        if (configuration.isEmpty()) {
            configuration = context;
        }

        ExecutionTask.Builder builder = ExecutionTask.newBuilder()
                .setTaskId(taskId != null && !taskId.isBlank() ? taskId : toTaskId(task))
                .setRunId(task.runId().value())
                .setNodeId(task.nodeId().value())
                .setNodeName(text(context, "__node_name__", task.nodeId().value()))
                .setNodeType(text(context, "__node_type__", text(context, "nodeType", task.nodeId().value())))
                .setAttempt(task.attempt())
                .setContext(mapToStruct(context))
                .setConfiguration(mapToStruct(configuration))
                .setScheduledAt(toProtoTimestamp(Instant.now()));

        String tenantId = text(context, NodeExecutionTask.TENANT_ID_KEY, "");
        if (tenantId.isBlank() && task.token() != null && task.token().tenantId() != null) {
            tenantId = task.token().tenantId().value();
        }
        if (!tenantId.isBlank()) {
            builder.setTenantId(tenantId);
        }

        String requestId = text(context, NodeExecutionTask.REQUEST_ID_KEY, "");
        if (!requestId.isBlank()) {
            builder.setRequestId(requestId);
        }
        String userId = text(context, NodeExecutionTask.USER_ID_KEY, "");
        if (!userId.isBlank()) {
            builder.setUserId(userId);
        }

        if (task.token() != null && task.token().token() != null) {
            builder.setExecutionToken(task.token().token());
        }
        if (queueLeaseId != null && !queueLeaseId.isBlank()) {
            builder.setQueueLeaseId(queueLeaseId);
        }
        builder.setQueueFencingToken(queueFencingToken);

        long timeoutSeconds = longValue(context.get(NodeExecutionTask.TIMEOUT_SECONDS_KEY));
        if (timeoutSeconds > 0) {
            builder.setTimeoutSeconds(timeoutSeconds);
        }

        return builder.build();
    }

    public Optional<TenantId> toTenantId(TaskResult result) {
        if (result == null || result.getTenantId() == null || result.getTenantId().isBlank()) {
            return Optional.empty();
        }
        return Optional.of(TenantId.of(result.getTenantId()));
    }

    public String toTaskId(NodeExecutionTask task) {
        return task.taskId();
    }

    public String toTaskId(TaskResult result) {
        if (result.getTaskId() != null && !result.getTaskId().isBlank()) {
            return result.getTaskId();
        }
        NodeExecutionResults.validateExternalAttempt(result.getAttempt());
        return NodeExecutionTask.taskId(
                WorkflowRunId.of(result.getRunId()),
                NodeId.of(result.getNodeId()),
                result.getAttempt());
    }

    // ==================== UTILITY METHODS ====================

    public Timestamp toProtoTimestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    public Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(
                timestamp.getSeconds(),
                timestamp.getNanos());
    }

    public RunStatus toProtoRunStatus(tech.kayys.gamelan.engine.run.RunStatus status) {
        return RunStatus.valueOf("RUN_STATUS_" + status.name());
    }

    public NodeExecutionStatus toDomainTaskStatus(TaskStatus status) {
        return NodeExecutionResults.statusFromExternal(status != null ? status.name() : null);
    }

    public Struct mapToStruct(Map<String, Object> map) {
        try {
            String json = objectMapper.writeValueAsString(map);
            Struct.Builder builder = Struct.newBuilder();
            com.google.protobuf.util.JsonFormat.parser()
                    .merge(json, builder);
            return builder.build();
        } catch (Exception e) {
            LOG.error("Failed to convert map to Struct", e);
            return Struct.getDefaultInstance();
        }
    }

    public Map<String, Object> structToMap(Struct struct) {
        try {
            String json = com.google.protobuf.util.JsonFormat.printer()
                    .print(struct);
            return objectMapper.readValue(json,
                    new com.fasterxml.jackson.core.type.TypeReference<>() {
                    });
        } catch (Exception e) {
            LOG.error("Failed to convert Struct to map", e);
            return Map.of();
        }
    }

    public tech.kayys.gamelan.engine.error.ErrorInfo toDomainErrorInfo(ErrorInfo error) {
        return new tech.kayys.gamelan.engine.error.ErrorInfo(
                error.getCode(),
                error.getMessage(),
                error.getStackTrace(),
                structToMap(error.getContext()));
    }

    private String text(Map<String, Object> map, String key, String fallback) {
        Object value = map.get(key);
        if (value == null) {
            return fallback;
        }
        String text = String.valueOf(value);
        return text.isBlank() ? fallback : text;
    }

    private long longValue(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof String text && !text.isBlank()) {
            try {
                return Long.parseLong(text);
            } catch (NumberFormatException ignored) {
                return 0L;
            }
        }
        return 0L;
    }
}
