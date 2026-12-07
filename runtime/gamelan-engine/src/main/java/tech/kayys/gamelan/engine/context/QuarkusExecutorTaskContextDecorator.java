package tech.kayys.gamelan.engine.context;

import java.util.Objects;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.sdk.executor.core.ExecutorTaskContextDecorator;

/**
 * Quarkus implementation of the portable executor task-context hook.
 *
 * <p>This adapter deliberately delegates scope lifecycle management to the
 * shared {@link QuarkusRequestContextTaskDecorator}; it does not maintain a
 * second request-scope implementation.</p>
 */
@ApplicationScoped
public class QuarkusExecutorTaskContextDecorator implements ExecutorTaskContextDecorator {

    @Inject
    QuarkusRequestContextTaskDecorator requestContextDecorator;

    @Override
    public <T> Uni<T> withContext(
            RequestContextSnapshot snapshot,
            Supplier<Uni<T>> pipeline) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(pipeline, "pipeline");
        return requestContextDecorator.withContext(snapshot, pipeline);
    }
}
