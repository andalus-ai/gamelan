package tech.kayys.gamelan.scheduler;

import java.time.Instant;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;

/**
 * @deprecated Queue metadata is part of the portable engine SPI. This facade remains
 * for source compatibility with runtime adapters and integrations.
 */
@Deprecated(forRemoval = false)
public final class TaskQueueMetadata {
    public static final String DELIVERY_ATTEMPT_KEY = tech.kayys.gamelan.engine.queue.TaskQueueMetadata.DELIVERY_ATTEMPT_KEY;
    public static final String DEFER_COUNT_KEY = tech.kayys.gamelan.engine.queue.TaskQueueMetadata.DEFER_COUNT_KEY;
    public static final String FIRST_SEEN_AT_KEY = tech.kayys.gamelan.engine.queue.TaskQueueMetadata.FIRST_SEEN_AT_KEY;
    public static final String LAST_DEFER_REASON_KEY = tech.kayys.gamelan.engine.queue.TaskQueueMetadata.LAST_DEFER_REASON_KEY;
    private TaskQueueMetadata() {}
    public static int deliveryAttempt(NodeExecutionTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.deliveryAttempt(task); }
    public static int deferCount(NodeExecutionTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.deferCount(task); }
    public static Instant firstSeenAt(NodeExecutionTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.firstSeenAt(task); }
    public static String lastDeferReason(NodeExecutionTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.lastDeferReason(task); }
    public static NodeExecutionTask deferredTask(TaskQueue.QueuedTask task, String reason) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.deferredTask(task, reason); }
    public static NodeExecutionTask deliveryTask(NodeExecutionTask task, Instant firstSeenAt) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.deliveryTask(task, firstSeenAt); }
    public static NodeExecutionTask redeliveredTask(TaskQueue.QueuedTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.redeliveredTask(task); }
    public static NodeExecutionTask withoutQueueMetadata(NodeExecutionTask task) { return tech.kayys.gamelan.engine.queue.TaskQueueMetadata.withoutQueueMetadata(task); }
}
