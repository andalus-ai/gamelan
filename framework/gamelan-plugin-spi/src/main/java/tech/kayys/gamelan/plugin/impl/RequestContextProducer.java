package tech.kayys.gamelan.plugin.impl;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.engine.context.RequestContext;

/**
 * CDI adapter for the plugin module's request-aware security implementation.
 * The portable RequestContext type itself remains free of CDI dependencies.
 */
@ApplicationScoped
public class RequestContextProducer {

    @Produces
    @RequestScoped
    public RequestContext requestContext() {
        return new RequestContext();
    }
}
