package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class InMemoryGrpcTaskStreamBrokerOwnershipTest {

    @Test
    void onlyTheAssignedExecutorCanAcknowledgeOrCompleteTask() {
        InMemoryGrpcTaskStreamBroker broker = new InMemoryGrpcTaskStreamBroker();
        NodeExecutionTask task = task();
        broker.assign("executor-a", task).await().indefinitely();

        assertThrows(SecurityException.class,
                () -> broker.verifyOwnership("executor-b", task.taskId()).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.acknowledge("executor-b", task.taskId()).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.complete("executor-b", task.taskId()).await().indefinitely());

        assertDoesNotThrow(() -> broker.acknowledge("executor-a", task.taskId()).await().indefinitely());
        assertDoesNotThrow(() -> broker.complete("executor-a", task.taskId()).await().indefinitely());
    }

    @Test
    void fencedAssignmentRequiresExactLeaseAndTokenForAckAndCompletion() {
        InMemoryGrpcTaskStreamBroker broker = new InMemoryGrpcTaskStreamBroker();
        NodeExecutionTask task = task();
        DispatchContext current = new DispatchContext("lease-current", 17L);
        DispatchContext stale = new DispatchContext("lease-old", 16L);
        broker.assign("executor-a", task, current).await().indefinitely();

        GrpcTaskStreamBroker.StreamedTask delivery = broker.stream("executor-a", 1)
                .select().first(1)
                .collect().first()
                .await().atMost(java.time.Duration.ofSeconds(2));

        assertEquals(current, delivery.context());
        assertThrows(SecurityException.class,
                () -> broker.verifyOwnership("executor-a", task.taskId(), stale).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.acknowledge("executor-a", task.taskId()).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.acknowledge("executor-a", task.taskId(), stale).await().indefinitely());

        assertDoesNotThrow(() ->
                broker.acknowledge("executor-a", task.taskId(), current).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.complete("executor-a", task.taskId(), stale).await().indefinitely());
        assertDoesNotThrow(() ->
                broker.complete("executor-a", task.taskId(), current).await().indefinitely());
    }

    @Test
    void fencedOperationsRejectUnknownOrAlreadyCompletedAssignments() {
        InMemoryGrpcTaskStreamBroker broker = new InMemoryGrpcTaskStreamBroker();
        DispatchContext context = new DispatchContext("lease-replay", 5L);

        assertThrows(SecurityException.class,
                () -> broker.verifyOwnership("executor-a", "missing-task", context).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.acknowledge("executor-a", "missing-task", context).await().indefinitely());
        assertThrows(SecurityException.class,
                () -> broker.complete("executor-a", "missing-task", context).await().indefinitely());

        NodeExecutionTask task = task();
        broker.assign("executor-a", task, context).await().indefinitely();
        broker.complete("executor-a", task.taskId(), context).await().indefinitely();

        assertThrows(SecurityException.class,
                () -> broker.verifyOwnership("executor-a", task.taskId(), context).await().indefinitely());
    }

    private NodeExecutionTask task() {
        WorkflowRunId runId = WorkflowRunId.of("run-ownership");
        NodeId nodeId = NodeId.of("node-ownership");
        return new NodeExecutionTask(
                runId,
                nodeId,
                1,
                new ExecutionToken("token-ownership", runId, nodeId, 1, Instant.now().plusSeconds(60)),
                Map.of(),
                null);
    }
}
