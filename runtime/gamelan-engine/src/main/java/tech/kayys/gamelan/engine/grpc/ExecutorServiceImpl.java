package tech.kayys.gamelan.engine.grpc;

import io.quarkus.grpc.GrpcService;
import jakarta.annotation.security.RolesAllowed;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;
import tech.kayys.gamelan.dispatcher.GrpcTaskStreamBroker;
import tech.kayys.gamelan.dispatcher.DispatchContext;
import tech.kayys.gamelan.registry.ExecutorRegistryService;
import tech.kayys.gamelan.engine.executor.ExecutorInfo;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeResultHandlingOutcome;
import tech.kayys.gamelan.grpc.GrpcMapper;
import tech.kayys.gamelan.grpc.v1.*;

import com.google.protobuf.Empty;
import java.time.Instant;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * gRPC service for executor communication
 */
@GrpcService
public class ExecutorServiceImpl implements ExecutorService {

    private static final Logger LOG = LoggerFactory.getLogger(ExecutorServiceImpl.class);

    @Inject
    AuthenticatedExecutorIdentity executorIdentity;

    @Inject
    ExecutorRegistryService executorRegistry;

    @Inject
    WorkflowRunManager runManager;

    @Inject
    GrpcMapper mapper;

    @Inject
    GrpcTaskStreamBroker taskStreamBroker;

    // ==================== REGISTER EXECUTOR ====================

    // NOTE: If using strict gRPC, method names must match proto service.
    // Quarkus gRPC detects methods by name matching proto service methods.

    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    public Uni<ExecutorRegistration> registerExecutor(
            RegisterExecutorRequest request) {

        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        String executorType = executorType(request);
        LOG.info("gRPC: Registering executor: {}", request.getExecutorId());

        return executorIdentity.authorizeRegistration(caller, request.getExecutorId(), executorType)
                .chain(executorId -> {
                    ExecutorInfo executor = new ExecutorInfo(
                            executorId,
                            executorType,
                            tech.kayys.gamelan.engine.protocol.CommunicationType.GRPC,
                            request.getEndpoint(),
                            Duration.ofSeconds(30),
                            registrationMetadata(request));
                    return executorRegistry.registerExecutor(executor)
                            .replaceWith(ExecutorRegistration.newBuilder()
                                    .setExecutorId(executorId)
                                    .setStatus("REGISTERED")
                                    .setRegisteredAt(mapper.toProtoTimestamp(Instant.now()))
                                    .build());
                });
    }

    // ==================== UNREGISTER EXECUTOR ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    public Uni<Empty> unregisterExecutor(
            UnregisterExecutorRequest request) {

        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.revokeExecutor(caller, request.getExecutorId())
                .chain(executorId -> {
                    LOG.info("gRPC: Unregistering executor: {}", executorId);
                    return executorRegistry.unregisterExecutor(executorId)
                            .replaceWith(Empty.getDefaultInstance());
                });
    }

    // ==================== HEARTBEAT ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    public Uni<Empty> heartbeat(HeartbeatRequest request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutor(caller, request.getExecutorId())
                .chain(executorId -> heartbeat(request, executorId))
                .replaceWith(Empty.getDefaultInstance());
    }

    // ==================== STREAM TASKS (SERVER STREAMING) ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    @Override
    public Multi<ExecutionTask> streamTasks(
            StreamTasksRequest request) {

        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutor(caller, request.getExecutorId())
                .onItem().transformToMulti(executorId -> {
                    LOG.info("gRPC: Starting task stream for executor: {}", executorId);
                    if (taskStreamBroker == null) {
                        LOG.warn("gRPC task stream requested, but no task stream broker is available");
                        return Multi.createFrom().empty();
                    }
                    return taskStreamBroker.stream(executorId, request.getMaxConcurrent())
                            .onItem().transform(task -> mapper.toProtoExecutionTask(
                                    task.taskId(), task.task(),
                                    task.context().leaseId(), task.context().fencingToken()));
                });
    }

    // ==================== ACKNOWLEDGE TASK ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    @Override
    public Uni<Empty> acknowledgeTask(TaskAcknowledgement request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutorMessage(caller, request.getExecutorId())
                .chain(executorId -> {
                    LOG.trace("gRPC: Task acknowledged: {}", request.getTaskId());
                    DispatchContext context = new DispatchContext(
                            request.getQueueLeaseId(), request.getQueueFencingToken());
                    return acknowledgeTask(request.getTaskId(), executorId, context);
                })
                .replaceWith(Empty.getDefaultInstance());
    }

    // ==================== REPORT RESULTS (CLIENT STREAMING) ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    @Override
    public Uni<Empty> reportResults(Multi<TaskResult> results) {

        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        LOG.info("gRPC: Receiving task results stream");

        return results
                .onItem().transformToUniAndConcatenate(result ->
                        executorIdentity.authorizeExecutorMessage(caller, result.getExecutorId())
                                .chain(executorId -> handleTaskResult(result, executorId)))
                .collect().asList()
                .replaceWith(Empty.getDefaultInstance());
    }

    // ==================== EXECUTE STREAM (BIDIRECTIONAL) ====================

    @ExecutorRoleRequired
    @RolesAllowed("gamelan-executor")

    @Override
    public Multi<EngineMessage> executeStream(
            Multi<ExecutorMessage> request) {

        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        LOG.info("gRPC: Starting bidirectional stream");

        return request.onItem().transformToUniAndConcatenate(message -> {
            if (message.hasHeartbeat()) {
                HeartbeatRequest heartbeat = message.getHeartbeat();
                return executorIdentity.authorizeExecutor(caller, heartbeat.getExecutorId())
                        .chain(executorId -> heartbeat(heartbeat, executorId))
                        .replaceWith(EngineMessage.getDefaultInstance());
            } else if (message.hasResult()) {
                TaskResult result = message.getResult();
                return executorIdentity.authorizeExecutorMessage(caller, result.getExecutorId())
                        .chain(executorId -> handleTaskResult(result, executorId))
                        .replaceWith(EngineMessage.getDefaultInstance());
            } else if (message.hasAck()) {
                TaskAcknowledgement acknowledgement = message.getAck();
                return executorIdentity.authorizeExecutorMessage(caller, acknowledgement.getExecutorId())
                        .chain(executorId -> {
                            DispatchContext context = new DispatchContext(
                                    acknowledgement.getQueueLeaseId(), acknowledgement.getQueueFencingToken());
                            return acknowledgeTask(acknowledgement.getTaskId(), executorId, context);
                        })
                        .replaceWith(EngineMessage.getDefaultInstance());
            }
            return Uni.createFrom().item(EngineMessage.getDefaultInstance());
        });
    }

    private Uni<Void> heartbeat(HeartbeatRequest request, String executorId) {
        if (request.getExecutorId() == null || !executorId.equals(request.getExecutorId())) {
            throw new jakarta.ws.rs.ForbiddenException("The authenticated executor cannot heartbeat another executor");
        }
        return executorRegistry.heartbeat(executorId, request.getCurrentTaskCount());
    }

    private Uni<Void> handleTaskResult(TaskResult result, String authenticatedExecutorId) {
        NodeExecutionResult domainResult = mapper.toDomainNodeResult(result);
        Uni<Void> ownership = taskStreamBroker != null
                ? taskStreamBroker.verifyOwnership(
                        authenticatedExecutorId, mapper.toTaskId(result), dispatchContext(result))
                : requireBrokerForFencedResult(result);
        return ownership.chain(() -> {
            Uni<NodeResultHandlingOutcome> completion = mapper.toTenantId(result)
                    .map(tenantId -> runManager.onNodeExecutionCompletedWithOutcome(
                            domainResult,
                            tenantId,
                            result.getExecutionToken()))
                    .orElseGet(() -> runManager.onNodeExecutionCompletedWithOutcome(
                            domainResult,
                            result.getExecutionToken()));
            return completion.call(outcome -> completeStreamTask(result, authenticatedExecutorId))

                .invoke(outcome -> LOG.debug(
                        "Result processed: task={}, acceptance={}, duplicate={}, runUpdated={}",
                        result.getTaskId(),
                        outcome.acceptance(),
                        outcome.duplicate(),
                        outcome.runUpdated()))
                .replaceWithVoid();
        })
                .onFailure().invoke(error -> LOG.error("Failed to process result: {}", result.getTaskId(), error));
    }

    private Uni<Void> acknowledgeTask(String taskId, String executorId, DispatchContext context) {
        if (taskStreamBroker != null) {
            return taskStreamBroker.acknowledge(executorId, taskId, context);
        }
        return context.fenced()
                ? Uni.createFrom().failure(new SecurityException(
                        "Cannot acknowledge a fenced streamed task without its broker"))
                : Uni.createFrom().voidItem();
    }

    private DispatchContext dispatchContext(TaskResult result) {
        return new DispatchContext(result.getQueueLeaseId(), result.getQueueFencingToken());
    }

    private Uni<Void> requireBrokerForFencedResult(TaskResult result) {
        return dispatchContext(result).fenced()
                ? Uni.createFrom().failure(new SecurityException(
                        "Cannot accept a fenced streamed result without its broker"))
                : Uni.createFrom().voidItem();
    }

    private Uni<Void> completeStreamTask(TaskResult result, String executorId) {
        if (taskStreamBroker == null) {
            return Uni.createFrom().voidItem();
        }
        return taskStreamBroker.complete(
                executorId, mapper.toTaskId(result), dispatchContext(result));
    }

    private String executorType(RegisterExecutorRequest request) {
        if (request.getExecutorType() != null && !request.getExecutorType().isBlank()) {
            return request.getExecutorType();
        }
        if (request.getSupportedNodeTypesCount() > 0) {
            return request.getSupportedNodeTypes(0);
        }
        return "unspecified";
    }

    private Map<String, String> registrationMetadata(RegisterExecutorRequest request) {
        Map<String, String> metadata = new HashMap<>(request.getMetadataMap());
        if (request.getSupportedNodeTypesCount() > 0) {
            metadata.putIfAbsent("gamelan.supported-node-types",
                    String.join(",", request.getSupportedNodeTypesList()));
        }
        if (request.getMaxConcurrentTasks() > 0) {
            metadata.putIfAbsent(tech.kayys.gamelan.registry.LeastLoadedSelectionStrategy.METADATA_MAX_CONCURRENT_TASKS,
                    Integer.toString(request.getMaxConcurrentTasks()));
        }
        if (request.getEndpoint() == null || request.getEndpoint().isBlank()) {
            metadata.putIfAbsent(tech.kayys.gamelan.dispatcher.GrpcStreamTaskDispatcher.METADATA_GRPC_DELIVERY,
                    "stream");
        }
        return metadata;
    }
}
