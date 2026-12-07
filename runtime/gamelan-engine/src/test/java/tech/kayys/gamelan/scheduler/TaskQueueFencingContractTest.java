package tech.kayys.gamelan.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class TaskQueueFencingContractTest {

    @Test
    void legacyQueuedTaskConstructorsRemainUnfenced() {
        TaskQueue.QueuedTask minimal = new TaskQueue.QueuedTask("message-1", task());
        TaskQueue.QueuedTask withLease = new TaskQueue.QueuedTask(
                "message-2", task(), "lease-2", Instant.now().plusSeconds(30));

        assertEquals(TaskQueue.QueuedTask.UNFENCED, minimal.fencingToken());
        assertEquals(TaskQueue.QueuedTask.UNFENCED, withLease.fencingToken());
        assertFalse(minimal.hasFencingToken());
        assertFalse(withLease.hasFencingToken());
        assertEquals("lease-2", withLease.leaseId());
    }

    @Test
    void positiveFencingTokenIsPreservedAndNegativeTokenIsRejected() {
        TaskQueue.QueuedTask fenced = new TaskQueue.QueuedTask(
                "message-1", task(), "lease-1", Instant.now().plusSeconds(30), 42L);

        assertEquals(42L, fenced.fencingToken());
        assertTrue(fenced.hasFencingToken());
        assertThrows(IllegalArgumentException.class,
                () -> new TaskQueue.QueuedTask("message-1", task(), "lease-1", null, -1L));
    }

    @Test
    void legacyAdapterCannotAcknowledgeOrDeferFencedDelivery() {
        AtomicInteger enqueueCount = new AtomicInteger();
        TaskQueue legacyAdapter = new TaskQueue() {
            @Override
            public Uni<Void> enqueue(NodeExecutionTask task) {
                enqueueCount.incrementAndGet();
                return Uni.createFrom().voidItem();
            }

            @Override
            public Multi<QueuedTask> consume() {
                return Multi.createFrom().empty();
            }

            @Override
            public Uni<Void> acknowledge(String messageId) {
                return Uni.createFrom().voidItem();
            }
        };
        TaskQueue.QueuedTask fenced = new TaskQueue.QueuedTask(
                "message-1", task(), "lease-1", Instant.now().plusSeconds(30), 42L);

        assertFalse(legacyAdapter.supportsFencingTokens());
        assertThrows(UnsupportedOperationException.class,
                () -> legacyAdapter.acknowledge(fenced).await().indefinitely());
        assertThrows(UnsupportedOperationException.class,
                () -> legacyAdapter.defer(fenced, Duration.ZERO, "retry").await().indefinitely());
        assertEquals(0, enqueueCount.get(), "defer must fail before enqueueing a duplicate delivery");
    }

    private static NodeExecutionTask task() {
        return new NodeExecutionTask(
                WorkflowRunId.of("run-1"),
                NodeId.of("node-1"),
                1,
                null,
                Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent"),
                RetryPolicy.none());
    }
}
