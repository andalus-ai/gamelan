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
import org.mockito.InOrder;

import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.context.SecurityContext;
import tech.kayys.gamelan.engine.event.EventBus;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;
import tech.kayys.gamelan.engine.executor.ExecutorDispatcher;
import tech.kayys.gamelan.engine.persistence.PersistenceProvider;
import tech.kayys.gamelan.engine.plugin.GamelanPlugin;
import tech.kayys.gamelan.engine.plugin.PluginRegistry;
import tech.kayys.gamelan.engine.plugin.PluginRegistry.LoadedPlugin;
import tech.kayys.gamelan.engine.plugin.PluginRegistry.PluginState;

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

    @Test
    void stopsStartedPluginsInReverseOrderAndIsIdempotent() throws Exception {
        PluginRegistry registry = mock(PluginRegistry.class);
        LoadedPlugin alpha = loadedPlugin(PluginState.STARTED);
        LoadedPlugin zeta = loadedPlugin(PluginState.STARTED);
        LoadedPlugin inactive = loadedPlugin(PluginState.INITIALIZED);
        when(registry.getAllPlugins()).thenReturn(Map.of(
                "alpha", alpha, "zeta", zeta, "inactive", inactive));
        EmbeddedEngine embedded = new EmbeddedEngine(mock(WorkflowEngine.class), context(registry));

        embedded.start();
        embedded.close();
        embedded.close();

        InOrder order = org.mockito.Mockito.inOrder(zeta.getPlugin(), alpha.getPlugin());
        order.verify(zeta.getPlugin()).stop();
        order.verify(alpha.getPlugin()).stop();
        verify(inactive.getPlugin(), times(0)).stop();
        verify(zeta, times(1)).setState(PluginState.STOPPED);
        verify(alpha, times(1)).setState(PluginState.STOPPED);
        assertEquals(EmbeddedEngine.State.STOPPED, embedded.state());
    }

    @Test
    void continuesStoppingPluginsAndReportsFailures() throws Exception {
        PluginRegistry registry = mock(PluginRegistry.class);
        LoadedPlugin alpha = loadedPlugin(PluginState.STARTED);
        LoadedPlugin zeta = loadedPlugin(PluginState.STARTED);
        GamelanPlugin zetaPlugin = zeta.getPlugin();
        org.mockito.Mockito.doThrow(new IllegalStateException("cannot stop"))
                .when(zetaPlugin).stop();
        when(registry.getAllPlugins()).thenReturn(Map.of("alpha", alpha, "zeta", zeta));
        EmbeddedEngine embedded = new EmbeddedEngine(mock(WorkflowEngine.class), context(registry));

        IllegalStateException failure = assertThrows(IllegalStateException.class, embedded::close);

        assertEquals(1, failure.getSuppressed().length);
        verify(alpha.getPlugin()).stop();
        assertEquals(EmbeddedEngine.State.STOPPED, embedded.state());
    }

    @Test
    void cannotRestartAfterClose() {
        EmbeddedEngine embedded = new EmbeddedEngine(mock(WorkflowEngine.class), context());
        embedded.close();

        assertThrows(IllegalStateException.class, embedded::start);
        assertEquals(EmbeddedEngine.State.STOPPED, embedded.state());
    }

    private static LoadedPlugin loadedPlugin(PluginState state) {
        LoadedPlugin loaded = mock(LoadedPlugin.class);
        GamelanPlugin plugin = mock(GamelanPlugin.class);
        when(loaded.getState()).thenReturn(state);
        when(loaded.getPlugin()).thenReturn(plugin);
        return loaded;
    }

    private static EmbeddedEngineContext context() {
        return context(mock(PluginRegistry.class));
    }

    private static EmbeddedEngineContext context(PluginRegistry registry) {
        return context(registry, mock(Configuration.class));
    }

    private static EmbeddedEngineContext context(Configuration configuration) {
        return context(mock(PluginRegistry.class), configuration);
    }

    private static EmbeddedEngineContext context(PluginRegistry registry, Configuration configuration) {
        return EmbeddedEngineContext.builder()
                .clock(Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC))
                .pluginRegistry(registry)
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
