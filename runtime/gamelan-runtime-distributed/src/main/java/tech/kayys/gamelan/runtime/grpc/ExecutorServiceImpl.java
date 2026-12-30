package tech.kayys.gamelan.runtime.grpc;

import com.google.protobuf.Empty;
import io.quarkus.grpc.GrpcService;
import tech.kayys.gamelan.engine.grpc.AuthenticatedRequestContext;
import tech.kayys.gamelan.engine.grpc.AuthenticatedExecutorIdentity;
import tech.kayys.gamelan.engine.grpc.ExecutorRoleRequired;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.kayys.gamelan.dispatcher.DispatchContext;
import tech.kayys.gamelan.dispatcher.GrpcTaskStreamBroker;
import tech.kayys.gamelan.engine.protocol.CommunicationType;
import tech.kayys.gamelan.engine.executor.ExecutorInfo;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeResultHandlingOutcome;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;
import tech.kayys.gamelan.grpc.CommunicationTypeConverter;
import tech.kayys.gamelan.grpc.GrpcMapper;
import tech.kayys.gamelan.grpc.v1.*;
import tech.kayys.gamelan.registry.ExecutorRegistryService;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@GrpcService
public class ExecutorServiceImpl extends MutinyExecutorServiceGrpc.ExecutorServiceImplBase {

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
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Uni<ExecutorRegistration> registerExecutor(RegisterExecutorRequest request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        String executorType = executorType(request);
        LOG.info("Received registration request from executor: {}", request.getExecutorId());

        return executorIdentity.authorizeRegistration(caller, request.getExecutorId(), executorType)
                .chain(executorId -> {
                    ExecutorInfo executorInfo = new ExecutorInfo(
                            executorId, executorType, mapCommunicationType(request),
                            request.getEndpoint(), Duration.ofHours(24), registrationMetadata(request));
                    return executorRegistry.registerExecutor(executorInfo)
                            .map(v -> ExecutorRegistration.newBuilder()
                                    .setExecutorId(executorId)
                                    .setStatus("REGISTERED")
                                    .setRegisteredAt(mapper.toProtoTimestamp(Instant.now()))
                                    .build());
                });
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Uni<Empty> unregisterExecutor(UnregisterExecutorRequest request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.revokeExecutor(caller, request.getExecutorId())
                .chain(executorId -> {
                    LOG.info("Received unregistration request from executor: {}", executorId);
                    return executorRegistry.unregisterExecutor(executorId)
                            .map(v -> Empty.getDefaultInstance());
                });
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Uni<Empty> heartbeat(HeartbeatRequest request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutor(caller, request.getExecutorId())
                .chain(executorId -> heartbeat(request, executorId))
                .map(v -> Empty.getDefaultInstance());
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Multi<ExecutionTask> streamTasks(StreamTasksRequest request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutor(caller, request.getExecutorId())
                .onItem().transformToMulti(executorId -> {
                    LOG.info("Executor {} requested task stream", executorId);
                    if (taskStreamBroker == null) {
                        LOG.warn("Executor {} requested task stream, but no task stream broker is available", executorId);
                        return Multi.createFrom().empty();
                    }
                    return taskStreamBroker.stream(executorId, request.getMaxConcurrent())
                            .onItem().transform(task -> mapper.toProtoExecutionTask(
                                    task.taskId(), task.task(), task.context().leaseId(), task.context().fencingToken()));
                });
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Uni<Empty> acknowledgeTask(TaskAcknowledgement request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return executorIdentity.authorizeExecutorMessage(caller, request.getExecutorId())
                .chain(executorId -> {
                    LOG.trace("Task acknowledged: {}", request.getTaskId());
                    DispatchContext context = new DispatchContext(request.getQueueLeaseId(), request.getQueueFencingToken());
                    return acknowledgeTask(request.getTaskId(), executorId, context);
                })
                .replaceWith(Empty.getDefaultInstance());
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Uni<Empty> reportResults(Multi<TaskResult> request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return request
                .onItem().transformToUniAndConcatenate(result ->
                        executorIdentity.authorizeExecutorMessage(caller, result.getExecutorId())
                                .chain(executorId -> handleTaskResult(result, executorId)))
                .collect().asList()
                .replaceWith(Empty.getDefaultInstance());
    }
    @AuthenticatedRequestContext
    @ExecutorRoleRequired
    @Override
    public Multi<EngineMessage> executeStream(Multi<ExecutorMessage> request) {
        AuthenticatedExecutorIdentity.Caller caller = executorIdentity.capture();
        return request.onItem().transformToUniAndConcatenate(message -> {
            if (message.hasHeartbeat()) {
                HeartbeatRequest heartbeat = message.getHeartbeat();
                return executorIdentity.authorizeExecutor(caller, heartbeat.getExecutorId())
                        .chain(executorId -> heartbeat(heartbeat, executorId))
                        .replaceWith(EngineMessage.getDefaultInstance());
            }
            if (message.hasResult()) {
                TaskResult result = message.getResult();
                return executorIdentity.authorizeExecutorMessage(caller, result.getExecutorId())
                        .chain(executorId -> handleTaskResult(result, executorId))
                        .replaceWith(EngineMessage.getDefaultInstance());
            }
            if (message.hasAck()) {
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

    private CommunicationType mapCommunicationType(RegisterExecutorRequest request) {
        CommunicationType communicationType = CommunicationTypeConverter.fromGrpc(request.getCommunicationType());
        return communicationType == CommunicationType.UNSPECIFIED
                ? CommunicationType.GRPC
                : communicationType;
    }

    private Uni<Void> heartbeat(HeartbeatRequest request, String executorId) {
        if (request.getExecutorId() == null || !executorId.equals(request.getExecutorId())) {
            throw new jakarta.ws.rs.ForbiddenException("The authenticated executor cannot heartbeat another executor");
        }
        return executorRegistry.heartbeat(executorId, request.getCurrentTaskCount());
    }

    private Uni<Void> handleTaskResult(TaskResult result, String authenticatedExecutorId) {
        NodeExecutionResult domainResult = mapper.toDomainNodeResult(result);
        DispatchContext context = dispatchContext(result);
        Uni<Void> ownership = taskStreamBroker != null
                ? taskStreamBroker.verifyOwnership(authenticatedExecutorId, mapper.toTaskId(result), context)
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
                        "Processed result for task: {}, acceptance={}, duplicate={}, runUpdated={}",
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

    private Uni<Void> completeStreamTask(TaskResult result, String executorId) {
        if (taskStreamBroker == null) {
            return Uni.createFrom().voidItem();
        }
        return taskStreamBroker.complete(executorId, mapper.toTaskId(result), dispatchContext(result));
    }

    private DispatchContext dispatchContext(TaskResult result) {
        return new DispatchContext(result.getQueueLeaseId(), result.getQueueFencingToken());
    }

    private Uni<Void> requireBrokerForFencedResult(TaskResult result) {
        return dispatchContext(result).fenced()
                ? Uni.createFrom().failure(new SecurityException(
                        "Cannot accept a fenced streamed task result without its broker"))
                : Uni.createFrom().voidItem();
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
