package tech.kayys.gamelan.engine.plugin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.error.GamelanException;

class PluginRegistryTest {

    @Test
    void registersAndLooksUpPluginByMetadataId() {
        PluginRegistry registry = new PluginRegistry();
        PluginRegistry.LoadedPlugin loaded = loaded("audit");

        registry.register(loaded);

        assertTrue(registry.isRegistered("audit"));
        assertEquals(loaded, registry.getPlugin("audit").orElseThrow());
        assertEquals(1, registry.getPluginCount());
        assertEquals(Map.of("audit", loaded), registry.getAllPlugins());
        assertEquals(PluginRegistry.PluginState.LOADED, loaded.getState());
        assertEquals("audit", loaded.getMetadata().id());

        loaded.setState(PluginRegistry.PluginState.STARTED);
        assertEquals(PluginRegistry.PluginState.STARTED, loaded.getState());
    }

    @Test
    void rejectsDuplicatePluginIdsWithoutReplacingExistingPlugin() {
        PluginRegistry registry = new PluginRegistry();
        PluginRegistry.LoadedPlugin original = loaded("audit");
        PluginRegistry.LoadedPlugin duplicate = loaded("audit");
        registry.register(original);

        assertThrows(GamelanException.class, () -> registry.register(duplicate));

        assertEquals(original, registry.getPlugin("audit").orElseThrow());
    }

    @Test
    void unregisterIsIdempotent() {
        PluginRegistry registry = new PluginRegistry();
        registry.register(loaded("audit"));

        registry.unregister("audit");
        registry.unregister("audit");
        registry.unregister(null);

        assertFalse(registry.isRegistered("audit"));
        assertEquals(0, registry.getPluginCount());
    }

    private static PluginRegistry.LoadedPlugin loaded(String id) {
        PluginMetadata metadata = new PluginMetadata(
                id, id, "1.0.0", "test", "test plugin", null, null);
        return new PluginRegistry.LoadedPlugin(new TestPlugin(metadata), metadata);
    }

    private record TestPlugin(PluginMetadata metadata) implements GamelanPlugin {
        @Override
        public void initialize(PluginContext context) {
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }

        @Override
        public PluginMetadata getMetadata() {
            return metadata;
        }
    }
}
