package tech.kayys.gamelan.sdk.executor;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.core.eventbus.EventBus;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.protocol.CommunicationType;
import tech.kayys.gamelan.sdk.executor.core.ExecutorTransport;
import tech.kayys.gamelan.sdk.executor.core.WorkflowExecutor;
import tech.kayys.gamelan.engine.executor.ExecutorInfo;

/**
 * Transport implementation for local (same JVM) communication via Vert.x
 * EventBus
 */
@ApplicationScoped
public class LocalExecutorTransport implements ExecutorTransport {

    private static final Logger LOG = LoggerFactory.getLogger(LocalExecutorTransport.class);
    private static final String TOPIC_TASKS = "gamelan.tasks";
    private static final String TOPIC_RESULTS = "gamelan.results";
    private static final String TOPIC_REGISTER = "gamelan.executor.register";
    private static final String TOPIC_UNREGISTER = "gamelan.executor.unregister";
    private static final String TOPIC_HEARTBEAT = "gamelan.executor.heartbeat";

    private final java.util.Set<String> registeredExecutorIds = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @Inject
    EventBus eventBus;

    @Override
    public CommunicationType getCommunicationType() {
        return CommunicationType.LOCAL;
    }

    @Override
    public Uni<Void> register(List<WorkflowExecutor> executors) {
        return Uni.createFrom().item(() -> {
            executors.forEach(executor -> {
                String executorId = "local-" + executor.getExecutorType();
                registeredExecutorIds.add(executorId);
                LOG.info("Registering local executor via EventBus: {} (id: {})", executor.getExecutorType(),
                        executorId);

                ExecutorInfo info = new ExecutorInfo(
                        executorId,
                        executor.getExecutorType(),
                        CommunicationType.LOCAL,
                        "local",
                        Duration.ofSeconds(30),
                        Map.of());

                eventBus.publish(TOPIC_REGISTER, io.vertx.core.json.JsonObject.mapFrom(info));
            });
            return null;
        });
    }

    @Override
    public Uni<Void> unregister() {
        return Uni.createFrom().item(() -> {
            LOG.info("Unregistering local executors via EventBus");
            registeredExecutorIds.clear();
            eventBus.publish(TOPIC_UNREGISTER, "all");
            return null;
        });
    }

    @Override
    public Multi<NodeExecutionTask> receiveTasks() {
        return eventBus.<io.vertx.core.json.JsonObject>consumer(TOPIC_TASKS)
                .toMulti()
                .map(msg -> msg.body().mapTo(NodeExecutionTask.class));
    }

    @Override
    public Uni<Void> sendResult(NodeExecutionResult result) {
        return Uni.createFrom().item(() -> {
            eventBus.publish(TOPIC_RESULTS, toJson(result));
            return null;
        });
    }

    /**
     * The JSON the engine reads as a {@code DefaultNodeExecutionResult}: its record components, written one by one. Serialising the result object
     * itself does not work, because an executor's result can be any {@code NodeExecutionResult} (the runtime wraps it) and Jackson only finds the
     * legacy getters of those, so {@code runId} and {@code attempt} were missing and the engine dropped every result as malformed.
     */
    static io.vertx.core.json.JsonObject toJson(NodeExecutionResult result) {
        io.vertx.core.json.JsonObject json = new io.vertx.core.json.JsonObject()
                .put("runId", result.runId().value())
                .put("nodeId", result.nodeId().value())
                .put("attempt", result.attempt())
                .put("status", result.status().name())
                .put("output", result.output() == null ? new io.vertx.core.json.JsonObject() : io.vertx.core.json.JsonObject.mapFrom(result.output()));
        if (result.error() != null) {
            json.put("error", io.vertx.core.json.JsonObject.mapFrom(result.error()));
        }
        if (result.status() == NodeExecutionStatus.WAITING && result.waitTimeout() != null) {
            json.put("waitTimeoutMillis", result.waitTimeout().toMillis()); // the engine turns it into the persisted wait deadline
        }
        if (result.executionToken() != null) {
            var token = result.executionToken();
            io.vertx.core.json.JsonObject tokenJson = new io.vertx.core.json.JsonObject()
                    .put("token", token.token())
                    .put("runId", token.runId().value())
                    .put("nodeId", token.nodeId().value())
                    .put("attempt", token.attempt())
                    .put("expiresAt", token.expiresAt().toString());
            if (token.tenantId() != null) {
                tokenJson.put("tenantId", token.tenantId().value());
                json.put("tenantId", token.tenantId().value()); // the engine routes the result to this tenant's run
            }
            json.put("executionToken", tokenJson);
        }
        return json;
    }

    @Override
    public Uni<Void> sendHeartbeat() {
        return Uni.createFrom().item(() -> {
            registeredExecutorIds.forEach(id -> eventBus.publish(TOPIC_HEARTBEAT, id));
            return null;
        });
    }
}
