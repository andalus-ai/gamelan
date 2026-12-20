package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.signal.Signal;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;

class WorkflowRunEntityMapperTest {

    private static final TenantId TENANT = TenantId.of("tenant-1");
    private static final NodeId NODE_ID = NodeId.of("node-1");

    @Test
    void roundTrip_preservesCompletedRunSnapshot() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of("input", "value"));

        run.start();
        run.startNode(NODE_ID, 1);
        run.completeNode(NODE_ID, 1, Map.of("result", "ok"));
        run.markEventsAsCommitted();

        WorkflowRunEntity entity = WorkflowRunEntityMapper.toEntity(run);
        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(entity, definition);

        assertEquals(run.getId(), restored.getId());
        assertEquals(TENANT, restored.getTenantId());
        assertEquals("1.0.0", entity.getDefinitionVersion());
        assertEquals("1.0.0", restored.createSnapshot().definitionVersion());
        assertEquals(RunStatus.COMPLETED, restored.getStatus());
        assertEquals("value", restored.getContext().getVariable("input"));
        assertEquals(NodeExecutionStatus.COMPLETED, restored.getNodeExecution(NODE_ID).getStatus());
        assertEquals("ok", restored.getNodeExecution(NODE_ID).getOutput().get("result"));
        assertEquals(run.getVersion(), restored.getVersion());
        assertNotNull(entity.getStartedAt());
        assertNotNull(entity.getCompletedAt());
        assertTrue(restored.getUncommittedEvents().isEmpty());
    }

    @Test
    void roundTripPreservesPartialCommitEventWatermark() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());
        run.start();

        var firstCommittedEvent = run.getUncommittedEvents().getFirst();
        run.markEventsAsCommitted(List.of(firstCommittedEvent));

        WorkflowRunEntity entity = WorkflowRunEntityMapper.toEntity(run);
        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(entity, definition);

        assertEquals(1L, restored.getEventSequence());
        assertEquals(0L, restored.getPersistenceRevision());
        assertEquals(run.getUncommittedEvents().size(), restored.getUncommittedEvents().size());
    }

    @Test
    void roundTrip_preservesFailedNodeErrorSnapshot() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        run.failNode(
                NODE_ID,
                1,
                new ErrorInfo("BOOM", "node failed", "stack", Map.of("retryable", true, "attemptLimit", 3)));

        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(WorkflowRunEntityMapper.toEntity(run), definition);

        assertEquals(NodeExecutionStatus.FAILED, restored.getNodeExecution(NODE_ID).getStatus());
        assertEquals("BOOM", restored.getNodeExecution(NODE_ID).getLastError().code());
        assertEquals("node failed", restored.getNodeExecution(NODE_ID).getLastError().message());
        assertEquals(true, restored.getNodeExecution(NODE_ID).getLastError().context().get("retryable"));
        assertEquals(3, restored.getNodeExecution(NODE_ID).getLastError().context().get("attemptLimit"));
    }

    @Test
    void roundTripKeepsEventSequenceSeparateFromPersistenceRevision() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());
        run.start();
        run.startNode(NODE_ID, 1);
        run.completeNode(NODE_ID, 1, Map.of());
        run.markEventsAsCommitted();

        WorkflowRunEntity entity = WorkflowRunEntityMapper.toEntity(run);
        assertEquals(run.getVersion(), entity.getEventSequence());
        assertEquals(run.getPersistenceRevision(), entity.getPersistenceRevision());

        entity.setVersion(7L);
        entity.setEventSequence(3L);
        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(entity, definition);

        assertEquals(3L, restored.getVersion(), "event watermark comes from event_sequence");
        assertEquals(7L, restored.getPersistenceRevision(), "optimistic revision comes from version");
        restored.markSnapshotPersisted(8L);
        assertEquals(3L, restored.getVersion(), "snapshot writes must not change event sequence");
        assertEquals(8L, restored.getPersistenceRevision());
    }

    @Test
    void legacyErrorSnapshotConstructorDefaultsContextToEmpty() {
        assertEquals(Map.of(), new tech.kayys.gamelan.engine.error.ErrorSnapshot("BOOM", "failed", "stack").context());
    }

    @Test
    void roundTrip_preservesWaitDeadline() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        Instant deadline = Instant.parse("2026-12-17T12:00:00Z");
        run.getNodeExecution(NODE_ID).markWaiting(deadline);

        WorkflowRunEntity entity = WorkflowRunEntityMapper.toEntity(run);
        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(entity, definition);

        assertEquals(deadline, entity.getNodeExecutions().get(NODE_ID.value()).waitDeadlineAt());
        assertEquals(deadline, restored.getNodeExecution(NODE_ID).getWaitDeadlineAt());
    }

    @Test
    void roundTrip_preservesRetryDueTime() {
        WorkflowDefinition definition = workflow(List.of(retryingNode()), CompensationPolicy.disabled());
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        run.failNode(NODE_ID, 1, new ErrorInfo("TRANSIENT", "try again", "stack", Map.of()));

        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(WorkflowRunEntityMapper.toEntity(run), definition);

        assertEquals(NodeExecutionStatus.RETRYING, restored.getNodeExecution(NODE_ID).getStatus());
        assertEquals(run.getNodeExecution(NODE_ID).getRetryAt(), restored.getNodeExecution(NODE_ID).getRetryAt());
    }

    @Test
    void roundTrip_preservesSuspendedWaitState() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        run.suspend("waiting for callback", NODE_ID);

        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(WorkflowRunEntityMapper.toEntity(run), definition);
        restored.signal(new Signal("approved", NODE_ID, Map.of("approved", true), Instant.now()));

        assertEquals(RunStatus.RUNNING, restored.getStatus());
        assertEquals(true, restored.getContext().getVariable("approved"));
    }

    @Test
    void roundTrip_preservesPendingSignals() {
        WorkflowDefinition definition = workflow();
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        run.signal(new Signal("approved", NODE_ID, Map.of("approved", true), Instant.now()));

        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(WorkflowRunEntityMapper.toEntity(run), definition);
        restored.suspend("waiting for callback", NODE_ID);

        assertEquals(RunStatus.RUNNING, restored.getStatus());
        assertEquals(true, restored.getContext().getVariable("approved"));
    }

    @Test
    void roundTrip_preservesCompensationState() {
        NodeDefinition secondNode = node(NodeId.of("node-2"), List.of(NODE_ID), true);
        WorkflowDefinition definition = workflow(List.of(node(), secondNode), CompensationPolicy.enabledDefault());
        WorkflowRun run = WorkflowRun.create(TENANT, definition, Map.of());

        run.start();
        run.startNode(NODE_ID, 1);
        run.completeNode(NODE_ID, 1, Map.of());
        run.fail(new ErrorInfo("BOOM", "run failed", "stack", Map.of()));

        WorkflowRun restored = WorkflowRunEntityMapper.toDomain(WorkflowRunEntityMapper.toEntity(run), definition);

        assertEquals(RunStatus.COMPENSATING, restored.getStatus());
        assertEquals(NODE_ID, restored.getNextNodeToCompensate());
    }

    private static WorkflowDefinition workflow() {
        return workflow(List.of(node()), CompensationPolicy.disabled());
    }

    private static WorkflowDefinition workflow(List<NodeDefinition> nodes, CompensationPolicy compensationPolicy) {
        return new WorkflowDefinition(
                WorkflowDefinitionId.of("wf-1"),
                TENANT,
                "test-workflow",
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                nodes,
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                compensationPolicy);
    }

    private static NodeDefinition node() {
        return node(NODE_ID, List.of(), false);
    }

    private static NodeDefinition node(NodeId nodeId, List<NodeId> dependsOn, boolean critical) {
        return node(nodeId, dependsOn, critical, RetryPolicy.none());
    }

    private static NodeDefinition retryingNode() {
        return node(
                NODE_ID,
                List.of(),
                false,
                new RetryPolicy(2, Duration.ofSeconds(30), Duration.ofSeconds(30), 1.0, List.of()));
    }

    private static NodeDefinition node(
            NodeId nodeId,
            List<NodeId> dependsOn,
            boolean critical,
            RetryPolicy retryPolicy) {
        return new NodeDefinition(
                nodeId,
                nodeId.value(),
                NodeType.TASK,
                "local",
                Map.of(),
                dependsOn,
                List.of(),
                retryPolicy,
                Duration.ZERO,
                critical);
    }
}
