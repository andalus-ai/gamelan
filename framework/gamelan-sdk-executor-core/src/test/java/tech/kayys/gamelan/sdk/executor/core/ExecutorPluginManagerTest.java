package tech.kayys.gamelan.sdk.executor.core;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.plugin.PluginHost;

class ExecutorPluginManagerTest {

    @Test
    void initializesWithoutPluginHost() {
        Instance<PluginHost> pluginHosts = mock();
        when(pluginHosts.isResolvable()).thenReturn(false);

        ExecutorPluginManager manager = new ExecutorPluginManager();
        manager.pluginHosts = pluginHosts;

        manager.init();

        assertTrue(manager.getPlugins().isEmpty());
        verify(pluginHosts, never()).get();
    }
}
