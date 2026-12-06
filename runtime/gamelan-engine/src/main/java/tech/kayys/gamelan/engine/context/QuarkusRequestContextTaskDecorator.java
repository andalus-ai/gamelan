package tech.kayys.gamelan.engine.context;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

import io.quarkus.arc.Arc;
import io.quarkus.arc.ManagedContext;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

/**
 * Decorates asynchronous tasks and Mutiny pipelines with an isolated CDI request context.
 *
 * <p>If a request context is already active, its previous identity is restored
 * after the nested task. Otherwise, a new context is activated and terminated.
 * This avoids sharing a mutable request-scoped bean between concurrent tasks.</p>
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
        if (!alreadyActive) {
            requestScope.activate();
        }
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
            restoreOrTerminate(requestScope, alreadyActive, context, previous);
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
            if (!alreadyActive) {
                requestScope.activate();
            }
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
                                requestScope, alreadyActive, activeContext, previousSnapshot));
            } catch (RuntimeException | Error failure) {
                restoreOrTerminate(requestScope, alreadyActive, context, previous);
                throw failure;
            }
        });
    }

    private static void restoreOrTerminate(
            ManagedContext requestScope,
            boolean alreadyActive,
            RequestContext context,
            RequestContextSnapshot previous) {
        if (alreadyActive) {
            if (context != null && previous != null) {
                context.restore(previous);
            }
        } else {
            requestScope.terminate();
        }
    }

    /** Wrap a Supplier for APIs that accept supplier-style task callbacks. */
    public <T> Supplier<T> wrapSupplier(RequestContextSnapshot snapshot, Supplier<T> task) {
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
