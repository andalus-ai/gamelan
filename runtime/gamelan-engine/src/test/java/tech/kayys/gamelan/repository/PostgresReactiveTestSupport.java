package tech.kayys.gamelan.repository;

import java.util.function.Supplier;

import io.quarkus.vertx.VertxContextSupport;
import io.smallrye.mutiny.Uni;

/**
 * Runs Hibernate Reactive test operations on a duplicated Vert.x context while
 * keeping JUnit test methods synchronous and assertion-friendly.
 */
public final class PostgresReactiveTestSupport {

    private PostgresReactiveTestSupport() {
    }

    public static <T> T await(Supplier<Uni<T>> operation) {
        try {
            return VertxContextSupport.subscribeAndAwait(operation);
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Throwable failure) {
            throw new IllegalStateException("PostgreSQL reactive test operation failed", failure);
        }
    }
}
