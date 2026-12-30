package tech.kayys.gamelan.engine.plugin;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.event.EventBus;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.extension.ExtensionRegistry;
import tech.kayys.gamelan.engine.plugin.impl.DefaultPluginContext;

/**
 * Central plugin manager for loading, managing, and unloading plugins
 */
@ApplicationScoped
public class PluginManager implements PluginHost {

    private static final Logger LOG = LoggerFactory.getLogger(PluginManager.class);

    private final PluginRegistry registry = new PluginRegistry();
    private final Map<String, PluginClassLoader> classLoaders = new ConcurrentHashMap<>();
    private final ReentrantLock[] lifecycleLocks = createLifecycleLocks();

    @Inject
    ServiceRegistry serviceRegistry;

    @Inject
    jakarta.enterprise.inject.Instance<EventBus> eventBusInstance;

    @Inject
    jakarta.enterprise.inject.Instance<EventPublisher> eventPublisherInstance;

    @Inject
    ExtensionRegistry extensionRegistry;

    private String pluginDirectory = "/opt/gamelan/plugins";
    private String dataDirectory = "/opt/gamelan/plugin-data";

    /**
     * Load a plugin from a JAR file
     */
    public Uni<GamelanPlugin> loadPlugin(Path pluginJar) {
        return Uni.createFrom().item(() -> {
            PluginClassLoader classLoader = null;
            try {
                LOG.info("Loading plugin from: {}", pluginJar);
                classLoader = new PluginClassLoader(pluginJar, getClass().getClassLoader());

                ServiceLoader<GamelanPlugin> loader = ServiceLoader.load(GamelanPlugin.class, classLoader);
                Optional<GamelanPlugin> pluginOpt = loader.findFirst();
                if (pluginOpt.isEmpty()) {
                    throw new RuntimeException("No plugin found in JAR: " + pluginJar);
                }

                GamelanPlugin plugin = pluginOpt.get();
                PluginMetadata metadata = plugin.getMetadata();
                ReentrantLock lock = lifecycleLock(metadata.id());
                lock.lock();
                try {
                    if (registry.isRegistered(metadata.id())) {
                        throw new RuntimeException("Plugin already loaded: " + metadata.id());
                    }

                    String pluginDataDir = dataDirectory + "/" + metadata.id();
                    createDirectoryIfNotExists(Paths.get(pluginDataDir));
                    PluginContext context = new DefaultPluginContext(
                            metadata,
                            LoggerFactory.getLogger("plugin." + metadata.id()),
                            metadata.properties(),
                            serviceRegistry,
                            eventBusInstance.isResolvable() ? eventBusInstance.get() : null,
                            eventPublisherInstance.isResolvable() ? eventPublisherInstance.get() : null,
                            extensionRegistry,
                            pluginDataDir);

                    plugin.initialize(context);
                    PluginRegistry.LoadedPlugin loadedPlugin = new PluginRegistry.LoadedPlugin(plugin, metadata);
                    loadedPlugin.setState(PluginRegistry.PluginState.INITIALIZED);
                    registry.register(loadedPlugin);
                    classLoaders.put(metadata.id(), classLoader);

                    LOG.info("Plugin loaded successfully: {} v{}", metadata.name(), metadata.version());
                    return plugin;
                } finally {
                    lock.unlock();
                }
            } catch (PluginException e) {
                closeClassLoader(classLoader, "plugin JAR " + pluginJar);
                LOG.error("Failed to initialize plugin", e);
                throw new RuntimeException("Failed to initialize plugin: " + e.getMessage(), e);
            } catch (Exception e) {
                closeClassLoader(classLoader, "plugin JAR " + pluginJar);
                LOG.error("Failed to load plugin from: {}", pluginJar, e);
                throw new RuntimeException("Failed to load plugin: " + e.getMessage(), e);
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    /**
     * Register a plugin instance directly (programmatic registration)
     */
    public Uni<Void> registerPlugin(GamelanPlugin plugin) {
        return Uni.createFrom().item(() -> {
            PluginMetadata metadata = plugin.getMetadata();
            ReentrantLock lock = lifecycleLock(metadata.id());
            lock.lock();
            try {
                LOG.info("Registering plugin: {} v{}", metadata.name(), metadata.version());
                if (registry.isRegistered(metadata.id())) {
                    throw new RuntimeException("Plugin already registered: " + metadata.id());
                }

                String pluginDataDir = dataDirectory + "/" + metadata.id();
                createDirectoryIfNotExists(Paths.get(pluginDataDir));
                PluginContext context = new DefaultPluginContext(
                        metadata,
                        LoggerFactory.getLogger("plugin." + metadata.id()),
                        metadata.properties(),
                        serviceRegistry,
                        eventBusInstance.isResolvable() ? eventBusInstance.get() : null,
                        eventPublisherInstance.isResolvable() ? eventPublisherInstance.get() : null,
                        extensionRegistry,
                        pluginDataDir);

                plugin.initialize(context);
                PluginRegistry.LoadedPlugin loadedPlugin = new PluginRegistry.LoadedPlugin(plugin, metadata);
                loadedPlugin.setState(PluginRegistry.PluginState.INITIALIZED);
                registry.register(loadedPlugin);
                return (Void) null;
            } catch (PluginException e) {
                LOG.error("Failed to initialize registered plugin", e);
                throw new RuntimeException("Failed to initialize registered plugin: " + e.getMessage(), e);
            } catch (Exception e) {
                LOG.error("Failed to register plugin", e);
                throw new RuntimeException("Failed to register plugin: " + e.getMessage(), e);
            } finally {
                lock.unlock();
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    /**
     * Start a plugin
     */
    public Uni<Void> startPlugin(String pluginId) {
        return Uni.createFrom().item(() -> {
            ReentrantLock lock = lifecycleLock(pluginId);
            lock.lock();
            try {
                Optional<PluginRegistry.LoadedPlugin> loadedOpt = registry.getPlugin(pluginId);
                if (loadedOpt.isEmpty()) {
                    throw new RuntimeException("Plugin not found: " + pluginId);
                }

                PluginRegistry.LoadedPlugin loaded = loadedOpt.get();
                loaded.getPlugin().start();
                loaded.setState(PluginRegistry.PluginState.STARTED);
                LOG.info("Plugin started: {}", pluginId);
                return (Void) null;
            } catch (PluginException e) {
                LOG.error("Failed to start plugin: {}", pluginId, e);
                throw new RuntimeException("Failed to start plugin: " + e.getMessage(), e);
            } finally {
                lock.unlock();
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    /**
     * Stop a plugin
     */
    public Uni<Void> stopPlugin(String pluginId) {
        return Uni.createFrom().item(() -> {
            ReentrantLock lock = lifecycleLock(pluginId);
            lock.lock();
            try {
                Optional<PluginRegistry.LoadedPlugin> loadedOpt = registry.getPlugin(pluginId);
                if (loadedOpt.isEmpty()) {
                    throw new RuntimeException("Plugin not found: " + pluginId);
                }

                PluginRegistry.LoadedPlugin loaded = loadedOpt.get();
                loaded.getPlugin().stop();
                loaded.setState(PluginRegistry.PluginState.STOPPED);
                LOG.info("Plugin stopped: {}", pluginId);
                return (Void) null;
            } catch (PluginException e) {
                LOG.error("Failed to stop plugin: {}", pluginId, e);
                throw new RuntimeException("Failed to stop plugin: " + e.getMessage(), e);
            } finally {
                lock.unlock();
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    /**
     * Unload a plugin
     */
    public Uni<Void> unloadPlugin(String pluginId) {
        return unloadPlugin(pluginId, null);
    }

    private Uni<Void> unloadPlugin(String pluginId, GamelanPlugin expectedPlugin) {
        return Uni.createFrom().item(() -> {
            ReentrantLock lock = lifecycleLock(pluginId);
            lock.lock();
            try {
                Optional<PluginRegistry.LoadedPlugin> loaded = registry.getPlugin(pluginId);
                if (expectedPlugin != null
                        && (loaded.isEmpty() || loaded.get().getPlugin() != expectedPlugin)) {
                    return (Void) null;
                }

                if (loaded.isPresent()) {
                    try {
                        loaded.get().getPlugin().stop();
                        loaded.get().setState(PluginRegistry.PluginState.STOPPED);
                    } catch (Exception e) {
                        LOG.warn("Plugin stop failed during unload; continuing cleanup: {}", pluginId, e);
                    }
                }

                registry.unregister(pluginId);
                PluginClassLoader classLoader = classLoaders.remove(pluginId);
                closeClassLoader(classLoader, "plugin " + pluginId);
                LOG.info("Plugin unloaded: {}", pluginId);
                return (Void) null;
            } finally {
                lock.unlock();
            }
        }).runSubscriptionOn(Infrastructure.getDefaultWorkerPool());
    }

    /**
     * Reload a plugin (hot-reload)
     */
    public Uni<GamelanPlugin> reloadPlugin(String pluginId, Path pluginJar) {
        return unloadPlugin(pluginId)
                .chain(() -> loadPlugin(pluginJar))
                .chain(plugin -> startPlugin(pluginId).replaceWith(plugin));
    }

    /**
     * Get a plugin by ID
     */
    public Optional<GamelanPlugin> getPlugin(String pluginId) {
        return registry.getPlugin(pluginId).map(PluginRegistry.LoadedPlugin::getPlugin);
    }

    /**
     * Get all loaded plugins
     */
    public List<GamelanPlugin> getAllPlugins() {
        return registry.getAllPlugins().values().stream()
                .map(PluginRegistry.LoadedPlugin::getPlugin)
                .toList();
    }

    /**
     * Get plugins by type
     */
    @SuppressWarnings("unchecked")
    public <T extends GamelanPlugin> List<T> getPluginsByType(Class<T> pluginType) {
        return registry.getAllPlugins().values().stream()
                .map(PluginRegistry.LoadedPlugin::getPlugin)
                .filter(pluginType::isInstance)
                .map(p -> (T) p)
                .toList();
    }

    /**
     * Discover and load all plugins from the plugin directory and classpath
     */
    public Uni<List<GamelanPlugin>> discoverAndLoadPlugins() {
        return Uni.createFrom().item(() -> new PluginDiscovery(
                        discoverClasspathPluginFactories(),
                        discoverPluginJars()))
                .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
                .chain(discovery -> loadDiscoveredPlugins(
                        discovery.classpathPluginFactories(), discovery.pluginJars()));
    }

    /**
     * Compose plugin lifecycle operations sequentially. Provider factories are
     * invoked only when their turn is reached, preserving ServiceLoader's
     * construct-initialize-start ordering.
     */
    Uni<List<GamelanPlugin>> loadDiscoveredPlugins(
            List<Supplier<GamelanPlugin>> classpathPluginFactories,
            List<Path> pluginJars) {
        List<GamelanPlugin> loadedPlugins = new ArrayList<>();
        Uni<Void> sequence = Uni.createFrom().voidItem();

        for (Supplier<GamelanPlugin> pluginFactory : classpathPluginFactories) {
            sequence = sequence.chain(() -> Uni.createFrom().item(pluginFactory::get)
                    .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
                    .chain(plugin -> registerAndStartClasspathPlugin(plugin, loadedPlugins))
                    .onFailure().invoke(failure -> LOG.error(
                            "Failed to instantiate classpath plugin provider: {}", pluginFactory, failure))
                    .onFailure().recoverWithNull());
        }
        for (Path pluginJar : pluginJars) {
            sequence = sequence.chain(() -> loadAndStartJarPlugin(pluginJar, loadedPlugins));
        }

        return sequence.replaceWith(loadedPlugins);
    }

    private Uni<Void> registerAndStartClasspathPlugin(
            GamelanPlugin plugin,
            List<GamelanPlugin> loadedPlugins) {
        return Uni.createFrom().item(plugin::getMetadata)
                .runSubscriptionOn(Infrastructure.getDefaultWorkerPool())
                .chain(metadata -> {
                    if (registry.isRegistered(metadata.id())) {
                        return Uni.createFrom().voidItem();
                    }

                    LOG.info("Discovered classpath plugin: {}", metadata.id());
                    return registerPlugin(plugin)
                            .chain(() -> startPlugin(metadata.id()))
                            .invoke(() -> loadedPlugins.add(plugin))
                            .onFailure().call(failure -> cleanupDiscoveredPlugin(metadata.id(), plugin))
                            .onFailure().invoke(failure -> LOG.error(
                                    "Failed to load classpath plugin: {}", plugin.getClass().getName(), failure))
                            .onFailure().recoverWithNull();
                })
                .onFailure().invoke(failure -> LOG.error(
                        "Failed to inspect classpath plugin: {}", plugin.getClass().getName(), failure))
                .onFailure().recoverWithNull();
    }

    private Uni<Void> loadAndStartJarPlugin(Path pluginJar, List<GamelanPlugin> loadedPlugins) {
        return loadPlugin(pluginJar)
                .chain(plugin -> {
                    String pluginId = plugin.getMetadata().id();
                    return startPlugin(pluginId)
                            .invoke(() -> loadedPlugins.add(plugin))
                            .onFailure().call(failure -> cleanupDiscoveredPlugin(pluginId, plugin));
                })
                .onFailure().invoke(failure -> LOG.error("Failed to load plugin from: {}", pluginJar, failure))
                .onFailure().recoverWithNull();
    }

    private Uni<Void> cleanupDiscoveredPlugin(String pluginId, GamelanPlugin expectedPlugin) {
        return unloadPlugin(pluginId, expectedPlugin);
    }

    private List<Supplier<GamelanPlugin>> discoverClasspathPluginFactories() {
        LOG.info("Discovering plugins from classpath...");
        return ServiceLoader.load(GamelanPlugin.class).stream()
                .<Supplier<GamelanPlugin>>map(provider -> provider::get)
                .toList();
    }

    private List<Path> discoverPluginJars() {
        Path pluginDir = Paths.get(pluginDirectory);
        if (!Files.exists(pluginDir)) {
            return List.of();
        }

        LOG.info("Scanning plugin directory: {}", pluginDirectory);
        List<Path> pluginJars = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(pluginDir, "*.jar")) {
            for (Path jarFile : stream) {
                pluginJars.add(jarFile);
            }
        } catch (IOException e) {
            LOG.error("Failed to scan plugin directory", e);
        }
        return pluginJars;
    }

    /**
     * Set the plugin directory
     */
    public void setPluginDirectory(String pluginDirectory) {
        this.pluginDirectory = pluginDirectory;
    }

    /**
     * Set the data directory
     */
    public void setDataDirectory(String dataDirectory) {
        this.dataDirectory = dataDirectory;
    }

    /**
     * Get the plugin registry (for internal use)
     */
    public PluginRegistry getRegistry() {
        return registry;
    }


    private ReentrantLock lifecycleLock(String pluginId) {
        if (pluginId == null || pluginId.isBlank()) {
            throw new IllegalArgumentException("pluginId must not be blank");
        }
        return lifecycleLocks[Math.floorMod(pluginId.hashCode(), lifecycleLocks.length)];
    }

    private static ReentrantLock[] createLifecycleLocks() {
        ReentrantLock[] locks = new ReentrantLock[64];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
        return locks;
    }

    private void createDirectoryIfNotExists(Path dir) {
        try {
            if (!Files.exists(dir)) {
                Files.createDirectories(dir);
            }
        } catch (IOException e) {
            LOG.warn("Failed to create directory: {}", dir, e);
        }
    }
    private void closeClassLoader(PluginClassLoader classLoader, String description) {
        if (classLoader == null) {
            return;
        }
        try {
            classLoader.close();
        } catch (IOException e) {
            LOG.warn("Failed to close classloader for {}", description, e);
        }
    }

    private record PluginDiscovery(
            List<Supplier<GamelanPlugin>> classpathPluginFactories,
            List<Path> pluginJars) {
        private PluginDiscovery {
            classpathPluginFactories = List.copyOf(classpathPluginFactories);
            pluginJars = List.copyOf(pluginJars);
        }
    }

}
