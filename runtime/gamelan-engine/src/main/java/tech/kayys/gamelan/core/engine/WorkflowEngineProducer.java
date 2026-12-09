package tech.kayys.gamelan.core.engine;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.core.execution.DefaultWorkflowEngine;
import tech.kayys.gamelan.engine.extension.ExtensionRegistry;

/**
 * CDI factory for the portable workflow engine implementation.
 *
 * <p>The engine itself has no container lifecycle or injection annotations;
 * the Quarkus runtime owns its construction and application scope.</p>
 */
@ApplicationScoped
public class WorkflowEngineProducer {

    @Produces
    @ApplicationScoped
    WorkflowEngine workflowEngine(ExtensionRegistry extensionRegistry) {
        return new DefaultWorkflowEngine(extensionRegistry);
    }
}
