package tech.kayys.gamelan.workflow;

import io.quarkus.runtime.Startup;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.eventbus.EventBus;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;

/**
 * Quarkus/Vert.x transport adapter for workflow orchestration signals.
 *
 * <p>The orchestrator owns workflow decisions; this adapter owns event-bus
 * subscriptions and translates transport messages into orchestration calls.</p>
 */
@Startup
@ApplicationScoped
public class VertxWorkflowOrchestratorEventAdapter {

    static final String RESULTS_ADDRESS = "gamelan.results";
    static final String RUN_UPDATED_ADDRESS = WorkflowRunUpdateEvent.ADDRESS;

    private static final Logger LOG =
            LoggerFactory.getLogger(VertxWorkflowOrchestratorEventAdapter.class);

    @Inject
    EventBus eventBus;

    @Inject
    WorkflowOrchestrator orchestrator;

    @PostConstruct
    void subscribe() {
        eventBus.<JsonObject>consumer(RESULTS_ADDRESS)
                .handler(message -> orchestrator.handleNodeResult(message.body())
                        .subscribe().with(
                                ignored -> LOG.debug("Executor result event handled"),
                                error -> LOG.error("Failed to handle executor result event", error)));

        eventBus.<Object>consumer(RUN_UPDATED_ADDRESS)
                .handler(message -> orchestrator.handleRunUpdate(message.body())
                        .subscribe().with(
                                ignored -> LOG.debug("Workflow run update event handled"),
                                error -> LOG.error("Failed to handle workflow run update event", error)));
    }
}
