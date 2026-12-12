package tech.kayys.gamelan.engine.execution;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.executor.ExecutorInfo;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;

/**
 * Portable boundary for delivering a scheduled node task to an executor.
 *
 * <p>Implementations may dispatch in-process or through a remote transport.
 * Queue consumption, lease renewal, and acknowledgement remain responsibilities
 * of the runtime that owns the task queue.</p>
 */
@FunctionalInterface
public interface TaskDispatchPort {

    /**
     * Dispatch a task with the ownership metadata for this delivery attempt.
     *
     * <p>A fenced context must be preserved by the implementation. An adapter
     * that cannot carry fencing metadata must fail rather than silently downgrade
     * the dispatch to an unfenced delivery.</p>
    */
    Uni<Void> dispatch(
            NodeExecutionTask task,
            ExecutorInfo executor,
            TaskDispatchContext context);
}
