package tech.kayys.gamelan.runtime.workflow;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.quarkus.vertx.ConsumeEvent;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import tech.kayys.gamelan.core.orchestration.WorkflowOrchestrator;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;

/**
 * Quarkus Vert.x EventBus adapter for portable workflow orchestration.
 *
 * <p>Transport payload decoding stays at the runtime boundary. The core
 * orchestrator receives the typed event (or the legacy string form) and does
 * not depend on Vert.x JSON or {@code @ConsumeEvent}.
 */
@ApplicationScoped
public class WorkflowRunUpdateEventConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(WorkflowRunUpdateEventConsumer.class);

    @Inject
    WorkflowOrchestrator orchestrator;

    @ConsumeEvent(WorkflowRunUpdateEvent.ADDRESS)
    public Uni<Void> onWorkflowRunUpdated(Object payload) {
        if (payload instanceof JsonObject json) {
            try {
                WorkflowRunUpdateEvent event = new WorkflowRunUpdateEvent(
                        json.getString("runId"),
                        json.getString("tenantId"),
                        json.getString("reason"));
                return orchestrator.onWorkflowRunUpdated(event);
            } catch (RuntimeException error) {
                LOG.warn("Ignoring malformed workflow run update: {}", error.getMessage());
                LOG.debug("Malformed workflow run update payload={}", json.encode(), error);
                return Uni.createFrom().voidItem();
            }
        }
        if (payload instanceof WorkflowRunUpdateEvent || payload instanceof String) {
            return orchestrator.onWorkflowRunUpdated(payload);
        }
        if (payload == null) {
            LOG.warn("Ignoring workflow run update without run id");
        } else {
            LOG.warn("Ignoring unsupported workflow run update payload type: {}", payload.getClass().getName());
        }
        return Uni.createFrom().voidItem();
    }
}
