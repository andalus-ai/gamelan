package tech.kayys.gamelan.core.engine;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.engine.plugin.PluginRegistry;

/**
 * CDI adapter for the framework-neutral plugin registry.
 *
 * <p>The registry itself is an ordinary Java object. This producer is the
 * only place where the Quarkus/CDI host assigns it an application scope.</p>
 */
@ApplicationScoped
public class PluginRegistryProducer {

    @Produces
    @ApplicationScoped
    PluginRegistry pluginRegistry() {
        return new PluginRegistry();
    }
}
