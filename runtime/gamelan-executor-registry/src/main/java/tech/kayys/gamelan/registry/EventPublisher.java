package tech.kayys.gamelan.registry;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.mutiny.Uni;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import static jakarta.interceptor.Interceptor.Priority.APPLICATION;

import tech.kayys.gamelan.engine.event.EventPublisherDiagnostics;
import tech.kayys.gamelan.engine.event.ExecutionEvent;
import tech.kayys.gamelan.engine.context.WorkflowContext;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Default Event Publisher - Publishes domain events (stub implementation)
 */
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class EventPublisher implements tech.kayys.gamelan.engine.event.EventPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(EventPublisher.class);
    private static final String EVENT_TOPIC = "workflow.events";

    // This publisher only logs, so these count what it discards. Without diagnostics() the runtime capability check reports it as
    // "event-publisher-unavailable: diagnostics-not-implemented", which fails startup validation for any runtime that includes this module.
    private final AtomicLong eventsDiscarded = new AtomicLong();
    private final AtomicLong systemEventsDiscarded = new AtomicLong();

    @Override
    public void publish(String eventType, Object payload, WorkflowContext workflowContext) {
        eventsDiscarded.incrementAndGet();
        LOG.debug("Publishing event: {} to topic: {}", eventType, EVENT_TOPIC);
    }

    @Override
    public void publishSystem(String eventType, Object payload) {
        systemEventsDiscarded.incrementAndGet();
        LOG.debug("Publishing system event: {} to topic: {}", eventType, EVENT_TOPIC);
    }

    @Override
    public Uni<Void> publish(List<ExecutionEvent> events) {
        eventsDiscarded.addAndGet(events.size());
        LOG.debug("Publishing {} events to topic: {}", events.size(), EVENT_TOPIC);
        return Uni.createFrom().voidItem();
    }

    @Override
    public Uni<Void> publishRetry(
            WorkflowRunId runId,
            NodeId nodeId) {
        return publishRetry(runId, null, nodeId);
    }

    @Override
    public Uni<Void> publishRetry(
            WorkflowRunId runId,
            TenantId tenantId,
            NodeId nodeId) {
        return publishRetry(runId, tenantId, nodeId, 0);
    }

    @Override
    public Uni<Void> publishRetry(
            WorkflowRunId runId,
            TenantId tenantId,
            NodeId nodeId,
            int attempt) {
        java.util.Map<String, Object> metadata = new java.util.HashMap<>();
        metadata.put("nodeId", nodeId.value());
        if (tenantId != null) {
            metadata.put("tenantId", tenantId.value());
        }
        if (attempt > 0) {
            metadata.put("attempt", attempt);
        }
        ExecutionEvent event = new tech.kayys.gamelan.engine.event.GenericExecutionEvent(
                runId,
                "RetryScheduled",
                "Node retry scheduled",
                java.time.Instant.now(),
                java.util.Map.copyOf(metadata));
        return publish(List.of(event));
    }

    @Override
    public EventPublisherDiagnostics diagnostics() {
        Map<String, Long> counters = new LinkedHashMap<>();
        counters.put("eventsDiscarded", eventsDiscarded.get());
        counters.put("systemEventsDiscarded", systemEventsDiscarded.get());
        return EventPublisherDiagnostics.available(getClass().getName(), counters, null, (Instant) null);
    }
}
