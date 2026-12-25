package tech.kayys.gamelan.repository;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.function.Supplier;

import io.quarkus.vertx.VertxContextSupport;
import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;

/**
 * Bridges blocking JUnit tests to Hibernate Reactive's required Vert.x context.
 *
 * <p>Use {@link #await(Uni)} when the operation has already been created and
 * {@link #awaitInContext(Supplier)} when creating it may itself touch the
 * reactive client. Both methods block only the calling JUnit thread.</p>
 */
public final class PostgresReactiveTestSupport {

    private PostgresReactiveTestSupport() {
    }

    public static <T> T await(Uni<T> operation) {
        return subscribeAndAwait(() -> operation);
    }

    public static <T> T awaitInContext(Supplier<Uni<T>> operation) {
        return subscribeAndAwait(operation);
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
                    return Uni.createFrom().deferred(() -> invokeUni(delegate, method, arguments));
                });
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
