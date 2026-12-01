package tech.kayys.gamelan.core.executor;

import java.util.Collection;
import java.util.Objects;

import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.executor.ExecutorClient;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;

/**
 * Plain-Java executor factory. Executor discovery is supplied explicitly by
 * the embedding application or by a hosting-runtime adapter.
 */
public final class ConfiguredExecutorClientFactory implements ExecutorClientFactory {

    private final ExecutorClientRegistry registry;
    private final Configuration configuration;

    public ConfiguredExecutorClientFactory(
            Collection<? extends ExecutorClient> clients,
            Configuration configuration) {
        this.registry = new ExecutorClientRegistry(clients);
        this.configuration = Objects.requireNonNull(configuration, "configuration");
    }

    @Override
    public ExecutorClient forNodeType(String nodeType) {
        Objects.requireNonNull(nodeType, "nodeType");
        String executorType = configuration.get("executor.mapping." + nodeType)
                .orElseThrow(() -> new IllegalStateException(
                        "No executor mapping configured for nodeType=" + nodeType));
        return registry.find(executorType)
                .orElseThrow(() -> new IllegalStateException(
                        "No executor for nodeType=" + nodeType));
    }
}
