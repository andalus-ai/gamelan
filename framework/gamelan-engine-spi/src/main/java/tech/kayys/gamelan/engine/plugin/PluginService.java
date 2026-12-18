package tech.kayys.gamelan.engine.plugin;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.event.EventBus;

/**
 * Unified plugin service that combines all plugin management functionality
 * with service registration and event publication.
 *
 * <p>Lifecycle behavior is defined by {@link PluginHost}; this aggregate
 * interface retains its existing method declarations for API compatibility.</p>
 */
public interface PluginService extends PluginHost, ServiceRegistry, EventBus {

    @Override
    Uni<GamelanPlugin> loadPlugin(Path pluginJar);

    @Override
    Uni<Void> registerPlugin(GamelanPlugin plugin);

    @Override
    Uni<Void> startPlugin(String pluginId);

    @Override
    Uni<Void> stopPlugin(String pluginId);

    @Override
    Uni<Void> unloadPlugin(String pluginId);

    @Override
    Uni<GamelanPlugin> reloadPlugin(String pluginId, Path pluginJar);

    @Override
    Optional<GamelanPlugin> getPlugin(String pluginId);

    @Override
    List<GamelanPlugin> getAllPlugins();

    @Override
    <T extends GamelanPlugin> List<T> getPluginsByType(Class<T> pluginType);

    @Override
    Uni<List<GamelanPlugin>> discoverAndLoadPlugins();

    @Override
    void setPluginDirectory(String pluginDirectory);

    @Override
    void setDataDirectory(String dataDirectory);
}
