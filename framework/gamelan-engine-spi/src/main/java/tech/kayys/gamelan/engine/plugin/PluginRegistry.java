package tech.kayys.gamelan.engine.plugin;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import tech.kayys.gamelan.engine.error.ErrorCode;
import tech.kayys.gamelan.engine.error.GamelanException;

/**
 * Thread-safe in-memory registry of loaded plugins.
 *
 * <p>This is a plain Java component. Hosting frameworks may expose it through
 * their own dependency-injection adapters, but the registry itself has no
 * container lifecycle or logging-provider dependency.</p>
 */
public class PluginRegistry {

    private final Map<String, LoadedPlugin> plugins = new ConcurrentHashMap<>();

    /**
     * Register a loaded plugin.
     *
     * @throws NullPointerException if the plugin or its metadata is missing
     * @throws GamelanException if a plugin with the same id is already registered
     */
    public void register(LoadedPlugin plugin) {
        Objects.requireNonNull(plugin, "plugin");
        String pluginId = Objects.requireNonNull(plugin.getMetadata(), "plugin metadata").id();
        LoadedPlugin previous = plugins.putIfAbsent(pluginId, plugin);
        if (previous != null) {
            throw new GamelanException(
                    ErrorCode.PLUGIN_INITIALIZATION_FAILED,
                    "Plugin already registered: " + pluginId);
        }
    }

    /** Unregister a plugin by id. */
    public void unregister(String pluginId) {
        if (pluginId != null) {
            plugins.remove(pluginId);
        }
    }

    /** Get a plugin by id. */
    public Optional<LoadedPlugin> getPlugin(String pluginId) {
        return Optional.ofNullable(plugins.get(pluginId));
    }

    /** Return an immutable snapshot of all registered plugins. */
    public Map<String, LoadedPlugin> getAllPlugins() {
        return Map.copyOf(plugins);
    }

    public boolean isRegistered(String pluginId) {
        return plugins.containsKey(pluginId);
    }

    public int getPluginCount() {
        return plugins.size();
    }

    /** Mutable runtime information for a loaded plugin. */
    public static class LoadedPlugin {
        private final GamelanPlugin plugin;
        private final PluginMetadata metadata;
        private final PluginClassLoader classLoader;
        private volatile PluginState state;

        public LoadedPlugin(GamelanPlugin plugin, PluginMetadata metadata,
                PluginClassLoader classLoader) {
            this.plugin = Objects.requireNonNull(plugin, "plugin");
            this.metadata = Objects.requireNonNull(metadata, "metadata");
            this.classLoader = classLoader;
            this.state = PluginState.LOADED;
        }

        public GamelanPlugin getPlugin() {
            return plugin;
        }

        public PluginMetadata getMetadata() {
            return metadata;
        }

        public PluginClassLoader getClassLoader() {
            return classLoader;
        }

        public PluginState getState() {
            return state;
        }

        public void setState(PluginState state) {
            this.state = Objects.requireNonNull(state, "state");
        }
    }

    public enum PluginState {
        LOADED,
        INITIALIZED,
        STARTED,
        STOPPED,
        FAILED
    }
}
