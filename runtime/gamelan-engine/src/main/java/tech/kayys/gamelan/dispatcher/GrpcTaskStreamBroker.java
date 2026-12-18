package tech.kayys.gamelan.dispatcher;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;

/**
 * Broker for gRPC pull/stream task delivery.
 *
 * Push transports dispatch directly to an executor endpoint. Stream transports
 * assign tasks to an executor inbox, then the executor pulls them through
 * ExecutorService.StreamTasks.
 */
public interface GrpcTaskStreamBroker {

    Uni<Void> assign(String executorId, NodeExecutionTask task);

    /**
     * Assign with queue ownership. Legacy brokers may handle unfenced work but
     * must reject fenced work unless they persist and validate the ownership.
     */
    default Uni<Void> assign(String executorId, NodeExecutionTask task, DispatchContext context) {
        DispatchContext effective = context != null ? context : DispatchContext.unfenced();
        if (effective.fenced()) {
            return Uni.createFrom().failure(new UnsupportedOperationException(
                    "gRPC task stream broker does not support queue fencing metadata"));
        }
        return assign(executorId, task);
    }

    Multi<StreamedTask> stream(String executorId, int maxConcurrent);

    /**
     * Marks a streamed task as accepted by an executor.
     *
     * <p>ACK is not completion. Brokers should keep the task recoverable until
     * {@link #complete(String)} is called after the engine durably processes the
     * result. In-memory brokers use ACK to avoid immediate redelivery on normal
     * stream reconnects; durable brokers can use it as lease/activity metadata.
     */
    Uni<Void> verifyOwnership(String executorId, String taskId);

    default Uni<Void> verifyOwnership(String executorId, String taskId, DispatchContext context) {
        return requireUnfenced(context, "verify ownership")
                .chain(() -> verifyOwnership(executorId, taskId));
    }

    Uni<Void> acknowledge(String executorId, String taskId);

    default Uni<Void> acknowledge(String executorId, String taskId, DispatchContext context) {
        return requireUnfenced(context, "acknowledgement")
                .chain(() -> acknowledge(executorId, taskId));
    }

    Uni<Void> complete(String executorId, String taskId);

    default Uni<Void> complete(String executorId, String taskId, DispatchContext context) {
        return requireUnfenced(context, "completion")
                .chain(() -> complete(executorId, taskId));
    }

    private static Uni<Void> requireUnfenced(DispatchContext context, String operation) {
        if (context != null && context.fenced()) {
            return Uni.createFrom().failure(new UnsupportedOperationException(
                    "gRPC task stream broker does not support fenced " + operation));
        }
        return Uni.createFrom().voidItem();
    }

    static String taskId(NodeExecutionTask task) {
        return task.taskId();
    }

    record StreamedTask(String taskId, NodeExecutionTask task, DispatchContext context) {
        public StreamedTask(String taskId, NodeExecutionTask task) {
            this(taskId, task, DispatchContext.unfenced());
        }

        public StreamedTask {
            context = context != null ? context : DispatchContext.unfenced();
        }
    }
}
