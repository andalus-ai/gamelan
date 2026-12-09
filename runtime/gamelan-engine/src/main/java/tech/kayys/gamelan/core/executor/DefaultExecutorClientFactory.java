package tech.kayys.gamelan.core.executor;

import java.util.List;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.executor.ExecutorClient;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;

/**
 * CDI adapter that delegates executor selection to the portable factory.
 *
 * <p>Keep container-specific discovery here; the selection and mapping logic
 * lives in {@link ConfiguredExecutorClientFactory}.</p>
 */
@ApplicationScoped
public class DefaultExecutorClientFactory implements ExecutorClientFactory {

    private final ConfiguredExecutorClientFactory delegate;

    @Inject
    public DefaultExecutorClientFactory(
            Instance<ExecutorClient> executorClients,
            Configuration config) {
        this.delegate = new ConfiguredExecutorClientFactory(
                executorClients.stream().toList(),
                config);
    }

    @Override
    public ExecutorClient forNodeType(String nodeType) {
        return delegate.forNodeType(nodeType);
    }
}
