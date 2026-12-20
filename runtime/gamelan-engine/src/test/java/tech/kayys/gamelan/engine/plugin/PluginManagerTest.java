package tech.kayys.gamelan.engine.plugin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import jakarta.enterprise.inject.Instance;
import tech.kayys.gamelan.engine.event.EventBus;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.extension.ExtensionRegistry;

class PluginManagerTest {

    @TempDir
    Path temporaryDirectory;

    private PluginManager pluginManager;
    private final List<String> lifecycle = new ArrayList<>();

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        pluginManager = new PluginManager();
        pluginManager.serviceRegistry = mock(ServiceRegistry.class);
        pluginManager.eventBusInstance = mock(Instance.class);
        pluginManager.eventPublisherInstance = mock(Instance.class);
        when(pluginManager.eventBusInstance.isResolvable()).thenReturn(false);
        when(pluginManager.eventPublisherInstance.isResolvable()).thenReturn(false);
        pluginManager.extensionRegistry = mock(ExtensionRegistry.class);
        pluginManager.setDataDirectory(temporaryDirectory.toString());
    }

    @Test
    void discoveryRunsPluginsSequentiallyAndContinuesAfterLifecycleFailure() {
        TestPlugin failing = new TestPlugin("failing", lifecycle, true);
        TestPlugin succeeding = new TestPlugin("succeeding", lifecycle, false);

        List<GamelanPlugin> loaded = pluginManager
                .loadDiscoveredPlugins(List.of(() -> failing, () -> succeeding), List.of())
                .await().atMost(Duration.ofSeconds(5));

        assertEquals(List.of(succeeding), loaded);
        assertTrue(pluginManager.getPlugin("succeeding").isPresent());
        assertFalse(pluginManager.getPlugin("failing").isPresent());
        assertEquals(List.of(
                "failing:initialize",
                "failing:start",
                "failing:stop",
                "succeeding:initialize",
                "succeeding:start"), lifecycle);
    }

    @Test
    void classpathProviderFactoriesRunOnTheWorkerPool() {
        Thread callerThread = Thread.currentThread();
        AtomicReference<Thread> factoryThread = new AtomicReference<>();
        TestPlugin plugin = new TestPlugin("worker-thread", lifecycle, false);

        pluginManager.loadDiscoveredPlugins(List.of(() -> {
            factoryThread.set(Thread.currentThread());
            return plugin;
        }), List.of()).await().atMost(Duration.ofSeconds(5));

        assertNotSame(callerThread, factoryThread.get(),
                "ServiceLoader provider construction must not run on the caller/event-loop thread");
        assertTrue(pluginManager.getPlugin("worker-thread").isPresent());
    }

    @Test
    void discoverySkipsAlreadyRegisteredClasspathPlugin() {
        TestPlugin plugin = new TestPlugin("existing", lifecycle, false);
        pluginManager.registerPlugin(plugin).await().atMost(Duration.ofSeconds(5));
        lifecycle.clear();

        List<GamelanPlugin> loaded = pluginManager
                .loadDiscoveredPlugins(List.of(() -> plugin), List.of())
                .await().atMost(Duration.ofSeconds(5));

        assertTrue(loaded.isEmpty());
        assertTrue(pluginManager.getPlugin("existing").isPresent());
        assertTrue(lifecycle.isEmpty());
    }

    private static final class TestPlugin implements GamelanPlugin {

        private final PluginMetadata metadata;
        private final List<String> lifecycle;
        private final boolean failStart;

        private TestPlugin(String id, List<String> lifecycle, boolean failStart) {
            this.metadata = new PluginMetadata(id, id, "1.0.0", "test", "test plugin", List.of(), java.util.Map.of());
            this.lifecycle = lifecycle;
            this.failStart = failStart;
        }

        @Override
        public void initialize(PluginContext context) {
            lifecycle.add(metadata.id() + ":initialize");
        }

        @Override
        public void start() throws PluginException {
            lifecycle.add(metadata.id() + ":start");
            if (failStart) {
                throw new PluginException(metadata.id(), "injected start failure");
            }
        }

        @Override
        public void stop() {
            lifecycle.add(metadata.id() + ":stop");
        }

        @Override
        public PluginMetadata getMetadata() {
            return metadata;
        }
    }
}
