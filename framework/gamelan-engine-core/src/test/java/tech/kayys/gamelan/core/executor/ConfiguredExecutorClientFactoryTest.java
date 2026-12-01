package tech.kayys.gamelan.core.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.executor.ExecutorClient;
import tech.kayys.gamelan.engine.node.NodeContext;
import tech.kayys.gamelan.engine.node.NodeResult;

class ConfiguredExecutorClientFactoryTest {

    @Test
    void resolvesExecutorFromExplicitRegistryAndConfiguration() {
        ExecutorClient expected = executor("http");
        Configuration configuration = configuration(Map.of("executor.mapping.http-node", "http"));

        ConfiguredExecutorClientFactory factory =
                new ConfiguredExecutorClientFactory(List.of(expected), configuration);

        assertEquals(expected, factory.forNodeType("http-node"));
    }

    @Test
    void rejectsDuplicateExecutorTypesAtConstruction() {
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutorClientRegistry(List.of(executor("http"), executor("http"))));
    }

    @Test
    void reportsMissingMapping() {
        ConfiguredExecutorClientFactory factory =
                new ConfiguredExecutorClientFactory(List.of(executor("http")), configuration(Map.of()));

        assertThrows(IllegalStateException.class, () -> factory.forNodeType("http-node"));
    }

    private static ExecutorClient executor(String type) {
        return new ExecutorClient() {
            @Override
            public String executorType() {
                return type;
            }

            @Override
            public CompletionStage<NodeResult> execute(NodeContext node, Map<String, Object> variables) {
                throw new UnsupportedOperationException("Not used by this test");
            }
        };
    }

    private static Configuration configuration(Map<String, String> values) {
        return new Configuration() {
            @Override
            public Optional<String> get(String key) {
                return Optional.ofNullable(values.get(key));
            }

            @Override
            public <T> Optional<T> get(String key, Class<T> type) {
                return get(key).map(value -> {
                    if (type == String.class) {
                        return type.cast(value);
                    }
                    throw new IllegalArgumentException("Unsupported test conversion: " + type);
                });
            }

            @Override
            public String require(String key) {
                return get(key).orElseThrow(() -> new IllegalStateException("Missing: " + key));
            }

            @Override
            public Configuration scoped(String prefix) {
                return this;
            }
        };
    }
}
