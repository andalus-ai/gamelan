package tech.kayys.gamelan.core.executor;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import tech.kayys.gamelan.engine.executor.ExecutorClient;

/**
 * Immutable, container-independent registry of executor clients.
 *
 * <p>Runtime integrations are responsible for discovering and supplying
 * implementations. The registry itself has no CDI or service-loader
 * dependency, which also makes it suitable for embedded engine setups.</p>
 */
public final class ExecutorClientRegistry {

    private final Map<String, ExecutorClient> clients;

    public ExecutorClientRegistry(Collection<? extends ExecutorClient> clients) {
        Objects.requireNonNull(clients, "clients");
        Map<String, ExecutorClient> registered = new LinkedHashMap<>();
        for (ExecutorClient client : clients) {
            Objects.requireNonNull(client, "executor client");
            String type = Objects.requireNonNull(client.executorType(), "executorType");
            if (type.isBlank()) {
                throw new IllegalArgumentException("executorType must not be blank");
            }
            ExecutorClient previous = registered.putIfAbsent(type, client);
            if (previous != null) {
                throw new IllegalArgumentException("Duplicate executor type: " + type);
            }
        }
        this.clients = Collections.unmodifiableMap(registered);
    }

    public Optional<ExecutorClient> find(String executorType) {
        return Optional.ofNullable(clients.get(Objects.requireNonNull(executorType, "executorType")));
    }

    public ExecutorClient require(String executorType) {
        return find(executorType).orElseThrow(
                () -> new IllegalStateException("No executor registered for type=" + executorType));
    }

    public Map<String, ExecutorClient> asMap() {
        return clients;
    }
}
