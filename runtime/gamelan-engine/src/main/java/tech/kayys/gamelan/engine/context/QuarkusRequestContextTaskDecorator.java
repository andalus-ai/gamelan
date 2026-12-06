package tech.kayys.gamelan.engine.context;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

import io.quarkus.arc.Arc;
import io.quarkus.arc.InjectableContext.ContextState;
import io.quarkus.arc.ManagedContext;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

/**
 * Decorates individual asynchronous tasks with an isolated CDI request context.
 *
 * <p>The snapshot is installed only for the duration of the decorated task.
 * If a request context is already active, its previous identity is restored
 * after the nested task. Otherwise, a new context is activated and terminated.
 * This avoids sharing a mutable request-scoped bean between worker threads.</p>
 *
 * <p>Decorate each executor callback that needs request identity. This class
 * does not claim to automatically propagate CDI context through an arbitrary
 * Mutiny pipeline.</p>
 */
@ApplicationScoped
public class QuarkusRequestContextTaskDecorator {

    @Inject
    Instance<RequestContext> requestContexts;

    /**
     * Run a task with the supplied request identity installed.
     *
     * @param snapshot immutable identity to install for this task
     * @param task task to execute
     * @return the task result
     */
    public <T> T call(RequestContextSnapshot snapshot, Callable<T> task) throws Exception {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(task, "task");

        ManagedContext requestScope = Arc.container().requestContext();
        boolean alreadyActive = requestScope.isActive();
        ContextState activatedState = alreadyActive ? null : requestScope.activate();
        RequestContext context = null;
        RequestContextSnapshot previous = null;

        try {
            context = requestContexts.get();
            if (alreadyActive) {
                previous = context.snapshot();
            }
            context.restore(snapshot);
            return task.call();
        } finally {
            if (alreadyActive) {
                if (context != null && previous != null) {
                    context.restore(previous);
                }
            } else {
                requestScope.terminate(activatedState);
            }
        }
    }

    /** Wrap a Callable so the snapshot is installed when the task actually runs. */
    public <T> Callable<T> wrap(RequestContextSnapshot snapshot, Callable<T> task) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(task, "task");
        return () -> call(snapshot, task);
    }

    /** Wrap a Runnable so the snapshot is installed when the task actually runs. */
    public Runnable wrap(RequestContextSnapshot snapshot, Runnable task) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(task, "task");
        return () -> {
            try {
                call(snapshot, () -> {
                    task.run();
                    return null;
                });
            } catch (RuntimeException | Error failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IllegalStateException("Request-scoped task failed", failure);
            }
        };
    }

    /**
     * Execute a Mutiny pipeline with the supplied request identity.
     *
     * <p>The Quarkus SmallRye Context Propagation extension must be present so
     * CDI request context is propagated through Mutiny operator callbacks.
     * The request scope remains active until the pipeline terminates, including
     * failure and cancellation.</p>
     */
    public <T> Uni<T> withContext(RequestContextSnapshot snapshot, Supplier<Uni<T>> pipeline) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(pipeline, "pipeline");

        return Uni.createFrom().deferred(() -> {
            ManagedContext requestScope = Arc.container().requestContext();
            boolean alreadyActive = requestScope.isActive();
            ContextState activatedState = alreadyActive ? null : requestScope.activate();
            RequestContext context = null;
            RequestContextSnapshot previous = null;

            try {
                context = requestContexts.get();
                if (alreadyActive) {
                    previous = context.snapshot();
                }
                context.restore(snapshot);

                RequestContext activeContext = context;
                RequestContextSnapshot previousSnapshot = previous;
                return Objects.requireNonNull(pipeline.get(), "pipeline result")
                        .eventually(() -> restoreOrTerminate(
                                requestScope, activatedState, alreadyActive, activeContext, previousSnapshot));
            } catch (RuntimeException | Error failure) {
                restoreOrTerminate(requestScope, activatedState, alreadyActive, context, previous);
                throw failure;
            }
        });
    }

    private static void restoreOrTerminate(
            ManagedContext requestScope,
            ContextState activatedState,
            boolean alreadyActive,
            RequestContext context,
            RequestContextSnapshot previous) {
        if (alreadyActive) {
            if (context != null && previous != null) {
                context.restore(previous);
            }
        } else {
            requestScope.terminate(activatedState);
        }
    }

    /** Wrap a Supplier for APIs that accept supplier-style task callbacks. */
    public <T> Supplier<T> wrap(RequestContextSnapshot snapshot, Supplier<T> task) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(task, "task");
        return () -> {
            try {
                return call(snapshot, task::get);
            } catch (RuntimeException | Error failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IllegalStateException("Request-scoped task failed", failure);
            }
        };
    }
}
