package tech.kayys.gamelan.kafka;

import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.reactive.messaging.annotations.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Consumes domain events to build read models.
 *
 * <p>Only built when the event publisher family is kafka. Its channel, "workflow-events", is fed by KafkaEventPublisher's emitter; with that
 * publisher not selected the channel has no producer and no connector, and Quarkus fails startup ("the connector attribute must be set").
 */
@IfBuildProperty(name = "gamelan.event.publisher.family", stringValue = "kafka")
@ApplicationScoped
public class KafkaEventConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaEventConsumer.class);

    @Inject
    EventProjectionService projectionService;

    /**
     * Consume domain events for projections
     */
    @Incoming("workflow-events")
    @Blocking
    public void consumeEvent(WorkflowEventMessage event) {
        LOG.trace("Processing event: type={}, runId={}",
                event.eventType(), event.runId());

        try {
            // Project event to read models
            projectionService.project(event)
                    .subscribe().with(
                            v -> LOG.trace("Event projected: {}", event.eventId()),
                            error -> LOG.error("Failed to project event", error));

        } catch (Exception e) {
            LOG.error("Failed to consume event", e);
        }
    }
}
