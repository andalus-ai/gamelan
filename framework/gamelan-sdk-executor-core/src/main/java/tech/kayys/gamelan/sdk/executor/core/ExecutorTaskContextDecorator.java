package tech.kayys.gamelan.sdk.executor.core;

import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.context.RequestContextSnapshot;

/**
 * Optional runtime adapter that installs a task's trusted request identity
 * while the executor's asynchronous pipeline is active.
 *
 * <p>The SDK defines only the contract. A hosting runtime (for example,
 * Quarkus) owns request-scope activation, propagation, restoration and cleanup.
 * Implementations must keep the supplied context active until the returned
 * Uni terminates, including failure and cancellation.</p>
 */
public interface ExecutorTaskContextDecorator {

    <T> Uni<T> withContext(RequestContextSnapshot snapshot, Supplier<Uni<T>> pipeline);
}
