package tech.kayys.gamelan.core.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.context.SecurityContext;
import tech.kayys.gamelan.engine.event.EventBus;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;
import tech.kayys.gamelan.engine.executor.ExecutorDispatcher;
import tech.kayys.gamelan.engine.persistence.PersistenceProvider;
import tech.kayys.gamelan.engine.plugin.PluginRegistry;

class EmbeddedEngineTest {

    @Test
    void initializesWorkflowEngineOnlyOnce() {
        WorkflowEngine workflowEngine = mock(WorkflowEngine.class);
        EmbeddedEngineContext context = context();
        EmbeddedEngine embedded = new EmbeddedEngine(workflowEngine, context);

        embedded.start();
        embedded.start();

        assertEquals(EmbeddedEngine.State.STARTED, embedded.state());
        verify(workflowEngine, times(1)).initialize(context);
    }

    @Test
    void exposesExplicitServicesWithoutContainerLookup() {
        Configuration configuration = mock(Configuration.class);
        EmbeddedEngineContext context = context(configuration);

        assertEquals(configuration, context.getService(Configuration.class));
        assertNotNull(context.attributes());
    }

    @Test
    void requiresAllRuntimePortsAtConstruction() {
        assertThrows(NullPointerException.class, () -> EmbeddedEngineContext.builder().build());
    }

    @Test
    void entersFailedStateWhenInitializationFails() {
        WorkflowEngine workflowEngine = mock(WorkflowEngine.class);
        org.mockito.Mockito.doThrow(new IllegalStateException("startup failed"))
                .when(workflowEngine).initialize(org.mockito.ArgumentMatchers.any());
        EmbeddedEngine embedded = new EmbeddedEngine(workflowEngine, context());

        assertThrows(IllegalStateException.class, embedded::start);
        assertEquals(EmbeddedEngine.State.FAILED, embedded.state());
        assertThrows(IllegalStateException.class, embedded::start);
    }

    private static EmbeddedEngineContext context() {
        return context(mock(Configuration.class));
    }

    private static EmbeddedEngineContext context(Configuration configuration) {
        return EmbeddedEngineContext.builder()
                .clock(Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC))
                .pluginRegistry(mock(PluginRegistry.class))
                .executorDispatcher(mock(ExecutorDispatcher.class))
                .eventBus(mock(EventBus.class))
                .persistence(mock(PersistenceProvider.class))
                .security(mock(SecurityContext.class))
                .eventPublisher(mock(EventPublisher.class))
                .configuration(configuration)
                .executorClientFactory(mock(ExecutorClientFactory.class))
                .service(String.class, "embedded-test")
                .build();
    }
}
