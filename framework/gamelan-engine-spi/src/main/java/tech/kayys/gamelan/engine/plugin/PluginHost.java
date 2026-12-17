package tech.kayys.gamelan.engine.plugin;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import io.smallrye.mutiny.Uni;

/**
 * Host-side lifecycle port for plugin discovery and management.
 *
 * <p>The contract is deliberately independent of a concrete plugin host.
 * Implementations may be supplied by an embedded JVM host, an application
 * runtime, or a framework integration.</p>
 */
public interface PluginHost {

    Uni<GamelanPlugin> loadPlugin(Path pluginJar);

    Uni<Void> registerPlugin(GamelanPlugin plugin);

    Uni<Void> startPlugin(String pluginId);

    Uni<Void> stopPlugin(String pluginId);

    Uni<Void> unloadPlugin(String pluginId);

    Uni<GamelanPlugin> reloadPlugin(String pluginId, Path pluginJar);

    Optional<GamelanPlugin> getPlugin(String pluginId);

    List<GamelanPlugin> getAllPlugins();

    <T extends GamelanPlugin> List<T> getPluginsByType(Class<T> pluginType);

    Uni<List<GamelanPlugin>> discoverAndLoadPlugins();

    void setPluginDirectory(String pluginDirectory);

    void setDataDirectory(String dataDirectory);
}
