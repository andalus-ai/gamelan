package tech.kayys.gamelan.core.engine;

import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import tech.kayys.gamelan.engine.config.Configuration;
import tech.kayys.gamelan.engine.context.EngineContext;
import tech.kayys.gamelan.engine.context.SecurityContext;
import tech.kayys.gamelan.engine.event.EventBus;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;
import tech.kayys.gamelan.engine.executor.ExecutorDispatcher;
import tech.kayys.gamelan.engine.persistence.PersistenceProvider;
import tech.kayys.gamelan.engine.plugin.PluginRegistry;

/**
 * Explicit, container-independent {@link EngineContext} for embedded use.
 *
 * <p>All runtime services are supplied by the embedding application. This
 * implementation deliberately performs no CDI lookups, service discovery,
 * listener startup, or implicit plugin loading.</p>
 */
public final class EmbeddedEngineContext implements EngineContext {

    private final Clock clock;
    private final PluginRegistry pluginRegistry;
    private final ExecutorDispatcher executorDispatcher;
    private final EventBus eventBus;
    private final PersistenceProvider persistence;
    private final SecurityContext security;
    private final EventPublisher eventPublisher;
    private final Configuration configuration;
    private final ExecutorClientFactory executorClientFactory;
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();
    private final Map<Class<?>, Object> services = new ConcurrentHashMap<>();

    private EmbeddedEngineContext(Builder builder) {
        this.clock = Objects.requireNonNull(builder.clock, "clock");
        this.pluginRegistry = Objects.requireNonNull(builder.pluginRegistry, "pluginRegistry");
        this.executorDispatcher = Objects.requireNonNull(builder.executorDispatcher, "executorDispatcher");
        this.eventBus = Objects.requireNonNull(builder.eventBus, "eventBus");
        this.persistence = Objects.requireNonNull(builder.persistence, "persistence");
        this.security = Objects.requireNonNull(builder.security, "security");
        this.eventPublisher = Objects.requireNonNull(builder.eventPublisher, "eventPublisher");
        this.configuration = Objects.requireNonNull(builder.configuration, "configuration");
        this.executorClientFactory = Objects.requireNonNull(builder.executorClientFactory, "executorClientFactory");
        this.services.putAll(builder.services);
        registerBuiltInServices();
    }

    public static Builder builder() {
        return new Builder();
    }

    private void registerBuiltInServices() {
        services.putIfAbsent(PluginRegistry.class, pluginRegistry);
        services.putIfAbsent(ExecutorDispatcher.class, executorDispatcher);
        services.putIfAbsent(EventBus.class, eventBus);
        services.putIfAbsent(PersistenceProvider.class, persistence);
        services.putIfAbsent(SecurityContext.class, security);
        services.putIfAbsent(EventPublisher.class, eventPublisher);
        services.putIfAbsent(Configuration.class, configuration);
        services.putIfAbsent(ExecutorClientFactory.class, executorClientFactory);
    }

    /**
     * Registers or replaces an application service for plugin/context lookup.
     */
    public <T> void registerService(Class<T> type, T service) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(service, "service");
        if (!type.isInstance(service)) {
            throw new IllegalArgumentException("Service does not implement " + type.getName());
        }
        services.put(type, service);
    }

    @Override
    public Clock clock() {
        return clock;
    }

    @Override
    public PluginRegistry pluginRegistry() {
        return pluginRegistry;
    }

    @Override
    public ExecutorDispatcher executorDispatcher() {
        return executorDispatcher;
    }

    @Override
    public EventBus eventBus() {
        return eventBus;
    }

    @Override
    public PersistenceProvider persistence() {
        return persistence;
    }

    @Override
    public SecurityContext security() {
        return security;
    }

    @Override
    public <T> T getService(Class<T> type) {
        Objects.requireNonNull(type, "type");
        Object service = services.get(type);
        if (service == null) {
            throw new IllegalStateException("No engine service registered for " + type.getName());
        }
        return type.cast(service);
    }

    @Override
    public Map<String, Object> attributes() {
        return attributes;
    }

    @Override
    public EventPublisher eventPublisher() {
        return eventPublisher;
    }

    @Override
    public Configuration configuration() {
        return configuration;
    }

    @Override
    public ExecutorClientFactory executorClientFactory() {
        return executorClientFactory;
    }

    public static final class Builder {
        private Clock clock = Clock.systemUTC();
        private PluginRegistry pluginRegistry;
        private ExecutorDispatcher executorDispatcher;
        private EventBus eventBus;
        private PersistenceProvider persistence;
        private SecurityContext security;
        private EventPublisher eventPublisher;
        private Configuration configuration;
        private ExecutorClientFactory executorClientFactory;
        private final Map<Class<?>, Object> services = new ConcurrentHashMap<>();

        private Builder() {
        }

        public Builder clock(Clock clock) {
            this.clock = clock;
            return this;
        }

        public Builder pluginRegistry(PluginRegistry pluginRegistry) {
            this.pluginRegistry = pluginRegistry;
            return this;
        }

        public Builder executorDispatcher(ExecutorDispatcher executorDispatcher) {
            this.executorDispatcher = executorDispatcher;
            return this;
        }

        public Builder eventBus(EventBus eventBus) {
            this.eventBus = eventBus;
            return this;
        }

        public Builder persistence(PersistenceProvider persistence) {
            this.persistence = persistence;
            return this;
        }

        public Builder security(SecurityContext security) {
            this.security = security;
            return this;
        }

        public Builder eventPublisher(EventPublisher eventPublisher) {
            this.eventPublisher = eventPublisher;
            return this;
        }

        public Builder configuration(Configuration configuration) {
            this.configuration = configuration;
            return this;
        }

        public Builder executorClientFactory(ExecutorClientFactory executorClientFactory) {
            this.executorClientFactory = executorClientFactory;
            return this;
        }

        public <T> Builder service(Class<T> type, T service) {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(service, "service");
            if (!type.isInstance(service)) {
                throw new IllegalArgumentException("Service does not implement " + type.getName());
            }
            services.put(type, service);
            return this;
        }

        public EmbeddedEngineContext build() {
            return new EmbeddedEngineContext(this);
        }
    }
}
