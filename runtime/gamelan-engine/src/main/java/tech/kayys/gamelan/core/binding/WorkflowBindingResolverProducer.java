package tech.kayys.gamelan.core.binding;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import tech.kayys.gamelan.engine.binding.WorkflowBindingResolver;

/** Registers the portable default resolver in the Quarkus runtime. */
@ApplicationScoped
public class WorkflowBindingResolverProducer {

    @Produces
    @ApplicationScoped
    WorkflowBindingResolver workflowBindingResolver() {
        return new DefaultWorkflowBindingResolver();
    }
}
