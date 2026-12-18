package tech.kayys.gamelan.workflow;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.core.Vertx;

/** Verifies that the Vert.x adapter forwards transport messages to the orchestrator. */
class VertxWorkflowOrchestratorEventAdapterTest {

    @Test
    void forwardsExecutorResultsAndRunUpdates() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            RecordingOrchestrator orchestrator = new RecordingOrchestrator();
            VertxWorkflowOrchestratorEventAdapter adapter = new VertxWorkflowOrchestratorEventAdapter();
            adapter.eventBus = vertx.eventBus();
            adapter.orchestrator = orchestrator;
            adapter.subscribe();

            vertx.eventBus().publish(
                    VertxWorkflowOrchestratorEventAdapter.RESULTS_ADDRESS,
                    new JsonObject().put("runId", "run-1"));
            vertx.eventBus().publish(
                    VertxWorkflowOrchestratorEventAdapter.RUN_UPDATED_ADDRESS,
                    "run-1");

            assertTrue(orchestrator.events.await(2, TimeUnit.SECONDS),
                    "both event-bus messages should reach the orchestration boundary");
            assertTrue(orchestrator.resultCount.get() == 1);
            assertTrue(orchestrator.runUpdateCount.get() == 1);
        } finally {
            vertx.close().await().atMost(java.time.Duration.ofSeconds(2));
        }
    }

    private static final class RecordingOrchestrator extends WorkflowOrchestrator {
        private final CountDownLatch events = new CountDownLatch(2);
        private final AtomicInteger resultCount = new AtomicInteger();
        private final AtomicInteger runUpdateCount = new AtomicInteger();

        @Override
        Uni<Void> handleNodeResult(JsonObject payload) {
            resultCount.incrementAndGet();
            events.countDown();
            return Uni.createFrom().voidItem();
        }

        @Override
        Uni<Void> handleRunUpdate(Object payload) {
            runUpdateCount.incrementAndGet();
            events.countDown();
            return Uni.createFrom().voidItem();
        }
    }
}
