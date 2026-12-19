package tech.kayys.gamelan.core.orchestration;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.core.engine.WorkflowEngine;
import tech.kayys.gamelan.core.binding.DefaultWorkflowBindingResolver;
import tech.kayys.gamelan.core.node.DefaultNodeExecutionContext;
import tech.kayys.gamelan.engine.context.EngineContext;
import tech.kayys.gamelan.engine.binding.WorkflowBinding;
import tech.kayys.gamelan.engine.binding.WorkflowBindingContext;
import tech.kayys.gamelan.engine.binding.WorkflowBindingResolver;
import tech.kayys.gamelan.engine.context.RequestContextSnapshot;
import tech.kayys.gamelan.engine.context.WorkflowContext;
import tech.kayys.gamelan.engine.error.ErrorCode;
import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.error.GamelanException;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;
import tech.kayys.gamelan.engine.node.DefaultNodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeContext;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeExecution;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeResult;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.DataBinding;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionService;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;
import tech.kayys.gamelan.engine.saga.CompensationErrors;
import tech.kayys.gamelan.engine.saga.CompensationService;

/**
 * WorkflowOrchestrator
 *
 * Orchestrates workflow execution by:
 * 1. Listening to workflow run state changes
 * 2. Scheduling ready nodes for execution
 * 3. Invoking WorkflowEngine.executeNode() for each node
 * 4. Handling node results and updating workflow state
 */
public class WorkflowOrchestrator {

        private static final Logger LOG = LoggerFactory.getLogger(WorkflowOrchestrator.class);

        private final WorkflowEngine workflowEngine;
        private final EngineContext engineContext;
        private final WorkflowRunRepository runRepository;
        private final WorkflowDefinitionService definitionService;
        private final WorkflowRunManager runManager;
        private final CompensationService compensationService;
        private final WorkflowBindingResolver bindingResolver;

        /**
         * Creates a portable orchestration driver from explicit runtime ports.
         * Hosting integrations are responsible for constructing and managing
         * the supplied services; this class performs no container lookups.
         */
        public WorkflowOrchestrator(
                        WorkflowEngine workflowEngine,
                        EngineContext engineContext,
                        WorkflowRunRepository runRepository,
                        WorkflowDefinitionService definitionService,
                        WorkflowRunManager runManager,
                        CompensationService compensationService) {
                this(workflowEngine, engineContext, runRepository, definitionService, runManager,
                                compensationService, new DefaultWorkflowBindingResolver());
        }

        /**
         * Creates an orchestrator with an explicitly supplied binding strategy.
         * The six-argument constructor remains the portable compatibility path.
         */
        public WorkflowOrchestrator(
                        WorkflowEngine workflowEngine,
                        EngineContext engineContext,
                        WorkflowRunRepository runRepository,
                        WorkflowDefinitionService definitionService,
                        WorkflowRunManager runManager,
                        CompensationService compensationService,
                        WorkflowBindingResolver bindingResolver) {
                this.workflowEngine = Objects.requireNonNull(workflowEngine, "workflowEngine");
                this.engineContext = Objects.requireNonNull(engineContext, "engineContext");
                this.runRepository = Objects.requireNonNull(runRepository, "runRepository");
                this.definitionService = Objects.requireNonNull(definitionService, "definitionService");
                this.runManager = Objects.requireNonNull(runManager, "runManager");
                this.compensationService = Objects.requireNonNull(compensationService, "compensationService");
                this.bindingResolver = Objects.requireNonNull(bindingResolver, "bindingResolver");
        }

        /**
         * Listens to workflow run updates and triggers node execution
         */
        public Uni<Void> onWorkflowRunUpdated(Object payload) {
                Optional<RunUpdateSignal> signal = decodeRunUpdate(payload);
                if (signal.isEmpty()) {
                        return Uni.createFrom().voidItem();
                }

                WorkflowRunId runId = signal.get().runId();
                Optional<TenantId> tenantId = signal.get().tenantId();
                String runIdValue = runId.value();
                LOG.info("Workflow run updated: {}", runIdValue);

                Uni<WorkflowRun> runLookup = tenantId
                                .map(tenant -> runRepository.findById(runId, tenant))
                                .orElseGet(() -> runRepository.findById(runId));

                return runLookup
                                .onItem().ifNull()
                                .failWith(() -> new GamelanException(
                                                ErrorCode.RUN_NOT_FOUND,
                                                "Run not found: " + runIdValue))
                                .chain(run -> {
                                        // Handle compensation if workflow is compensating
                                        if (run.getStatus() == RunStatus.COMPENSATING) {
                                                LOG.info("Workflow {} is compensating, triggering compensation coordinator",
                                                                runIdValue);
                                                return compensationService.compensate(run)
                                                                .flatMap(result -> {
                                                                        if (result.success()) {
                                                                                LOG.info("Compensation completed successfully for workflow {}",
                                                                                                runIdValue);
                                                                                return runManager.completeCompensation(
                                                                                                runId,
                                                                                                run.getTenantId());
                                                                        } else {
                                                                                LOG.error("Compensation failed for workflow {}: {}",
                                                                                                runIdValue,
                                                                                                result.message());
                                                                                return runManager.failCompensation(
                                                                                                runId,
                                                                                                run.getTenantId(),
                                                                                                CompensationErrors.failed(
                                                                                                                result.message()));
                                                                        }
                                                                });
                                        }

                                        // Only process if workflow is running
                                        if (run.getStatus() != RunStatus.RUNNING) {
                                                LOG.debug("Workflow {} is in status {}, skipping orchestration",
                                                                runIdValue, run.getStatus());
                                                return Uni.createFrom().voidItem();
                                        }

                                        // Get pending nodes
                                        List<NodeId> pendingNodes = run.getPendingNodes();
                                        if (pendingNodes.isEmpty()) {
                                                LOG.debug("No pending nodes for workflow {}", runIdValue);
                                                return Uni.createFrom().voidItem();
                                        }

                                        LOG.info("Orchestrating {} pending nodes for workflow {}",
                                                        pendingNodes.size(), runIdValue);

                                        // Get max parallel nodes from configuration (default: 10)
                                        int maxParallelNodes = resolveMaxParallelNodes();

                                        List<NodeId> nodesToExecute = pendingNodes;
                                        if (pendingNodes.size() > maxParallelNodes) {
                                                LOG.info("Throttling {} pending nodes to max parallel limit of {}",
                                                                pendingNodes.size(), maxParallelNodes);
                                                nodesToExecute = pendingNodes.stream()
                                                                .limit(maxParallelNodes)
                                                                .toList();
                                        }
                                        final List<NodeId> selectedNodes = nodesToExecute;

                                        // Execute pending nodes with bounded parallelism
                                        return definitionService.get(run.getDefinitionId(), run.getTenantId())
                                                        .chain(definition -> {
                                                                // Use Multi for bounded parallelism
                                                                // transformToUniAndMerge default concurrency is 128,
                                                                // but we want to control it via configuration
                                                                return io.smallrye.mutiny.Multi.createFrom()
                                                                                .iterable(selectedNodes)
                                                                                .map(nodeId -> new Object() {
                                                                                        final NodeDefinition def = definition
                                                                                                        .findNode(nodeId)
                                                                                                        .orElse(null);
                                                                                })
                                                                                .onItem()
                                                                                .transformToUniAndMerge(
                                                                                                item -> executeNodeForRun(
                                                                                                                run,
                                                                                                                definition,
                                                                                                                item.def))
                                                                                .collect().asList()
                                                                                .replaceWithVoid();
                                                        });
                                })
                                .onFailure()
                                .invoke(error -> LOG.error("Error orchestrating workflow {}", runIdValue, error));
        }

        Optional<RunUpdateSignal> decodeRunUpdate(Object payload) {
                if (payload instanceof WorkflowRunUpdateEvent event) {
                        return Optional.of(new RunUpdateSignal(event.workflowRunId(), event.tenant()));
                }
                if (payload instanceof String runIdValue) {
                        return decodeLegacyRunId(runIdValue);
                }
                if (payload == null) {
                        LOG.warn("Ignoring workflow run update without run id");
                } else {
                        LOG.warn("Ignoring unsupported workflow run update payload type: {}",
                                        payload.getClass().getName());
                }
                return Optional.empty();
        }

        private Optional<RunUpdateSignal> decodeLegacyRunId(String runIdValue) {
                if (runIdValue == null || runIdValue.isBlank()) {
                        LOG.warn("Ignoring workflow run update without run id");
                        return Optional.empty();
                }
                try {
                        return Optional.of(new RunUpdateSignal(
                                        WorkflowRunId.of(runIdValue.trim()),
                                        Optional.empty()));
                } catch (RuntimeException error) {
                        LOG.warn("Ignoring malformed workflow run update for run id '{}': {}",
                                        runIdValue,
                                        error.getMessage());
                        LOG.debug("Malformed workflow run update details", error);
                        return Optional.empty();
                }
        }

        /**
         * Execute a single node for a workflow run
         */
        private Uni<Void> executeNodeForRun(
                        WorkflowRun run,
                        WorkflowDefinition definition,
                        NodeDefinition nodeDef) {
                if (nodeDef == null) {
                        return Uni.createFrom().voidItem();
                }

                NodeId nodeId = nodeDef.id();
                NodeExecution nodeExec = run.getNodeExecution(nodeId);

                LOG.info("Executing node {} (type: {}) for run {}",
                                nodeId.value(), nodeDef.type(), run.getId().value());

                // Atomic node start with idempotency check
                return runRepository.withLock(run.getId(), freshRun -> {
                        NodeExecution freshExec = freshRun.getNodeExecution(nodeId);
                        if (freshExec.getStatus() != NodeExecutionStatus.PENDING
                                        || freshExec.isCompleted()) {
                                LOG.debug("Node {} already started or completed (status: {}), skipping execution",
                                                nodeId.value(), freshExec.getStatus());
                                return Uni.createFrom().item(Optional.<WorkflowRun>empty());
                        }

                        // Persist RUNNING before dispatch so another orchestrator instance cannot pick this node again.
                        freshRun.startNode(nodeId, freshExec.getAttempt());
                        return runRepository.update(freshRun).map(Optional::of);
                })
                                .chain(startedRun -> {
                                        if (startedRun.isEmpty()) {
                                                return Uni.createFrom().voidItem();
                                        }

                                        WorkflowRun activeRun = startedRun.get();
                                        NodeExecution activeExec = activeRun.getNodeExecution(nodeId);

                                        // Prepare node inputs from workflow context
                                        Map<String, Object> nodeInputs = prepareNodeInputs(activeRun, definition, nodeDef);

                                        // Create NodeContext
                                        NodeContext nodeContext = new NodeContext(
                                                        nodeId,
                                                        nodeDef.type().name(),
                                                        nodeInputs,
                                                        Map.of(
                                                                        "runId", activeRun.getId().value(),
                                                                        "attempt", activeExec.getAttempt(),
                                                                        "configuration", nodeDef.configuration()));

                                        // Create NodeExecutionContext
                                        // The workflow event may be processed after the originating HTTP request
                                        // scope has ended. Build a stable workflow-scoped identity from persisted data.
                                        // This is a correlation ID, not a claim about the original inbound request ID.
                                        RequestContextSnapshot requestContextSnapshot = new RequestContextSnapshot(
                                                        "workflow-run:" + activeRun.getId().value(),
                                                        Optional.ofNullable(activeRun.getTenantId()),
                                                        Optional.empty());

                                        DefaultNodeExecutionContext executionContext = new DefaultNodeExecutionContext(
                                                        engineContext,
                                                        new WorkflowContextAdapter(activeRun),
                                                        nodeContext,
                                                        requestContextSnapshot);

                                        // Execute via WorkflowEngine (applies interceptors)
                                        return workflowEngine.executeNode(nodeContext, executionContext)
                                                        .chain(result -> handleNodeResult(activeRun, nodeId,
                                                                        activeExec.getAttempt(), result,
                                                                        executionContext.getAddedVariables()));
                                })
                                .onFailure()
                                .recoverWithUni(error -> handleNodeError(run, nodeId, nodeExec.getAttempt(), error));
        }

        /**
         * Prepare node inputs from workflow context
         */
        private Map<String, Object> prepareNodeInputs(
                        WorkflowRun run,
                        WorkflowDefinition definition,
                        NodeDefinition nodeDef) {
                Map<String, Object> inputs = new java.util.LinkedHashMap<>();

                // Seed declared defaults before applying runtime values.
                nodeDef.inputs().forEach(input -> {
                        if (input.defaultValue() != null) {
                                inputs.put(input.name(), input.defaultValue());
                        }
                });

                // Preserve legacy dependency-prefixed variables for existing definitions.
                nodeDef.dependsOn().forEach(depId -> {
                        String prefix = depId.value() + ".";
                        run.getContext().getVariables().forEach((key, value) -> {
                                if (key.startsWith(prefix)) {
                                        inputs.put(key.substring(prefix.length()), value);
                                }
                        });
                });

                // Preserve legacy flat workflow-variable input behavior.
                run.getContext().getVariables().forEach((key, value) -> {
                        if (!key.contains(".")) {
                                inputs.put(key, value);
                        }
                });

                Map<String, Map<String, Object>> nodeOutputs = new java.util.LinkedHashMap<>();
                run.getAllNodeExecutions().forEach((sourceNodeId, execution) ->
                                nodeOutputs.put(sourceNodeId.value(), execution.getOutput()));

                Map<String, Object> variables = run.getContext().getVariables();
                WorkflowBindingContext bindingContext = new WorkflowBindingContext(
                                variables,
                                variables,
                                nodeOutputs,
                                run.getContext().getMetadata());

                // Explicit typed port bindings take precedence over legacy name-based inputs.
                for (DataBinding binding : definition.bindings()) {
                        if (!binding.targetNodeId().equals(nodeDef.id())) {
                                continue;
                        }
                        Object value = bindingResolver.resolve(
                                        WorkflowBinding.nodeOutput(
                                                        binding.sourceNodeId().value() + "." + binding.sourcePort()),
                                        bindingContext);
                        inputs.put(binding.targetPort(), value);
                }

                return Map.copyOf(inputs);
        }

        /**
         * Handle successful node execution result
         */
        @SuppressWarnings("unchecked")
        private Uni<Void> handleNodeResult(WorkflowRun run, NodeId nodeId, int attempt, NodeResult result,
                        Map<String, Object> addedVariables) {
                if (result.success()) {
                        LOG.info("Node {} completed successfully for run {}",
                                        nodeId.value(), run.getId().value());

                        Map<String, Object> finalOutput = new java.util.HashMap<>();
                        if (result.output() instanceof Map) {
                                finalOutput.putAll((Map<String, Object>) result.output());
                        } else if (result.output() != null) {
                                finalOutput.put("result", result.output());
                        }

                        // Merge variables added via executionContext.setVariable()
                        if (addedVariables != null) {
                                finalOutput.putAll(addedVariables);
                        }

                        return runManager.handleNodeResult(
                                        run.getId(),
                                        new DefaultNodeExecutionResult(
                                                        run.getId(),
                                                        nodeId,
                                                        attempt,
                                                        NodeExecutionStatus.COMPLETED,
                                                        finalOutput,
                                                        null,
                                                        null));
                } else {
                        String errorMsg = (result.metadata() != null && result.metadata().containsKey("error"))
                                        ? result.metadata().get("error").toString()
                                        : "Unknown error";

                        LOG.error("Node {} failed for run {}: {}",
                                        nodeId.value(), run.getId().value(), errorMsg);

                        return runManager.handleNodeResult(
                                        run.getId(),
                                        new DefaultNodeExecutionResult(
                                                        run.getId(),
                                                        nodeId,
                                                        attempt,
                                                        NodeExecutionStatus.FAILED,
                                                        null,
                                                        new ErrorInfo(
                                                                        "NODE_EXECUTION_FAILED",
                                                                        errorMsg,
                                                                        "",
                                                                        Map.of()),
                                                        null));
                }
        }

        /**
         * Handle technical error during node execution
         */
        private Uni<Void> handleNodeError(WorkflowRun run, NodeId nodeId, int attempt, Throwable error) {
                LOG.error("Technical error executing node {} for run {}: {}",
                                nodeId.value(), run.getId().value(), error.getMessage(), error);

                return runManager.handleNodeResult(
                                run.getId(),
                                new DefaultNodeExecutionResult(
                                                run.getId(),
                                                nodeId,
                                                attempt,
                                                NodeExecutionStatus.FAILED,
                                                null,
                                                new ErrorInfo(
                                                                "NODE_TECHNICAL_ERROR",
                                                                error.getMessage(),
                                                                getStackTrace(error),
                                                                Map.of()),
                                                null));
        }

        private String getStackTrace(Throwable error) {
                java.io.StringWriter sw = new java.io.StringWriter();
                error.printStackTrace(new java.io.PrintWriter(sw));
                return sw.toString();
        }

        private int resolveMaxParallelNodes() {
                if (engineContext == null || engineContext.configuration() == null) {
                        return 10;
                }

                int configured = engineContext.configuration()
                                .get("gamelan.orchestration.max-parallel-nodes", Integer.class)
                                .orElse(10);
                return Math.max(1, configured);
        }

        private static class WorkflowContextAdapter implements WorkflowContext {
                private final WorkflowRun run;

                public WorkflowContextAdapter(WorkflowRun run) {
                        this.run = run;
                }

                @Override
                public WorkflowRunId runId() {
                        return run.getId();
                }

                @Override
                public WorkflowDefinitionId definitionId() {
                        return run.getDefinitionId();
                }

                @Override
                public TenantId tenantId() {
                        return run.getTenantId();
                }

                @Override
                public RunStatus status() {
                        return run.getStatus();
                }

                @Override
                public Instant startedAt() {
                        return run.getStartedAt();
                }

                @Override
                public Instant updatedAt() {
                        return run.getLastUpdatedAt();
                }

                @Override
                public Map<String, Object> variables() {
                        return run.getContext().getVariables();
                }

                @Override
                public Map<NodeId, NodeResult> completedNodes() {
                        // Return actual completed nodes from the run
                        return run.getAllNodeExecutions().entrySet().stream()
                                        .filter(entry -> entry.getValue().isCompleted())
                                        .collect(java.util.stream.Collectors.toMap(
                                                        Map.Entry::getKey,
                                                        entry -> {
                                                                NodeExecution exec = entry.getValue();
                                                                return NodeResult.success(exec.getOutput());
                                                        }));
                }
        }

        record RunUpdateSignal(
                        WorkflowRunId runId,
                        Optional<TenantId> tenantId) {

                RunUpdateSignal {
                        java.util.Objects.requireNonNull(runId, "WorkflowRunId cannot be null");
                        tenantId = tenantId != null ? tenantId : Optional.empty();
                }
        }
}
