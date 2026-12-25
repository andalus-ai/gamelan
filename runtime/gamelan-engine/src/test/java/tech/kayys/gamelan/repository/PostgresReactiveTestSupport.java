package tech.kayys.gamelan.repository;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.function.Supplier;

import io.quarkus.vertx.VertxContextSupport;
import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;

/**
 * Bridges blocking JUnit contract tests to Hibernate Reactive's required Vert.x context.
 *
 * <p>The contract deliberately remains synchronous and backend-neutral. This adapter
 * moves each repository Uni subscription onto a duplicated Vert.x context while
 * preserving the contract's existing blocking assertions.</p>
 */
public final class PostgresReactiveTestSupport {

    private PostgresReactiveTestSupport() {
    }

    public static <T> T await(Uni<T> operation) {
        return subscribeAndAwait(() -> operation);
    }

    /**
     * Same as {@link #await(Uni)}, but builds the {@code Uni} inside the Vert.x context, which
     * is the safer shape when creating it already touches the reactive client.
     */
    public static <T> T await(Supplier<Uni<T>> operation) {
        return awaitInContext(operation);
    }

    /**
     * Same as {@link #await(Supplier)} under the name the Postgres integration tests call it by
     * (it cannot be confused with {@link #await(Uni)} when the argument is a lambda).
     */
    public static <T> T awaitInContext(Supplier<Uni<T>> operation) {
        return subscribeAndAwait(operation);
    }

    /** VertxContextSupport.subscribeAndAwait declares {@code throws Throwable}; surface it unchecked. */
    private static <T> T subscribeAndAwait(Supplier<Uni<T>> operation) {
        try {
            return VertxContextSupport.subscribeAndAwait(operation);
        } catch (Throwable failure) {
            throw propagate(failure);
        }
    }

    /**
     * Creates the reactive operation inside the duplicated Vert.x context.
     * Prefer this overload for operations whose Uni must be constructed on-context.
     */
    public static <T> T await(java.util.function.Supplier<Uni<T>> operation) {
        return VertxContextSupport.subscribeAndAwait(operation);
    }

    public static WorkflowRunRepository withVertxContext(WorkflowRunRepository delegate) {
        return (WorkflowRunRepository) Proxy.newProxyInstance(
                WorkflowRunRepository.class.getClassLoader(),
                new Class<?>[] { WorkflowRunRepository.class },
                (proxy, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return method.invoke(delegate, arguments);
                    }
                    if (!Uni.class.isAssignableFrom(method.getReturnType())) {
                        return invoke(delegate, method, arguments);
                    }
                    // The contract caller already subscribes through await(), which
                    // establishes the duplicated Vert.x context. Do not block and create
                    // a second context from inside this deferred subscription.
                    return Uni.createFrom().deferred(() -> invokeUni(delegate, method, arguments));
                });
    }

    private static <T> T subscribeAndAwait(Supplier<Uni<T>> operation) {
        try {
            return VertxContextSupport.subscribeAndAwait(operation);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting a reactive test operation", exception);
        } catch (RuntimeException | Error exception) {
            throw exception;
        } catch (Throwable exception) {
            throw new IllegalStateException("Reactive test operation failed", exception);
        }
    }

    @SuppressWarnings("unchecked")
    private static Uni<Object> invokeUni(
            WorkflowRunRepository delegate,
            java.lang.reflect.Method method,
            Object[] arguments) {
        return (Uni<Object>) invoke(delegate, method, arguments);
    }

    private static Object invoke(
            WorkflowRunRepository delegate,
            java.lang.reflect.Method method,
            Object[] arguments) {
        try {
            return method.invoke(delegate, arguments);
        } catch (InvocationTargetException exception) {
            throw propagate(exception.getCause());
        } catch (ReflectiveOperationException exception) {
            throw new IllegalStateException("Unable to invoke workflow repository test delegate", exception);
        }
    }

    private static RuntimeException propagate(Throwable cause) {
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(cause);
    }
}
