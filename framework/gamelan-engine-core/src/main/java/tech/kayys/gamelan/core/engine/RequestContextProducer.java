package tech.kayys.gamelan.core.engine;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.RequestScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.engine.context.RequestContext;

/**
 * Assigns the portable request-context holder a CDI request lifecycle.
 * The holder itself has no dependency on CDI or a particular host.
 */
@ApplicationScoped
public class RequestContextProducer {

    @Produces
    @RequestScoped
    public RequestContext requestContext() {
        return new RequestContext();
    }
}
