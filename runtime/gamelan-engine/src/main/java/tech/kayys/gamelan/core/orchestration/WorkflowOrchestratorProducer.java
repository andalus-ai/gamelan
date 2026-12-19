package tech.kayys.gamelan.core.orchestration;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.core.engine.WorkflowEngine;
import tech.kayys.gamelan.engine.context.EngineContext;
import tech.kayys.gamelan.engine.binding.WorkflowBindingResolver;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.saga.CompensationService;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionService;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;

/**
 * Quarkus composition root for the portable workflow orchestrator.
 *
 * <p>The orchestration implementation remains container-neutral. This producer
 * supplies the runtime-managed ports in hosted deployments; embedded hosts can
 * construct the same implementation directly.</p>
 */
@ApplicationScoped
public class WorkflowOrchestratorProducer {

    @Produces
    @ApplicationScoped
    WorkflowOrchestrator workflowOrchestrator(
            WorkflowEngine workflowEngine,
            EngineContext engineContext,
            WorkflowRunRepository runRepository,
            WorkflowDefinitionService definitionService,
            WorkflowRunManager runManager,
            CompensationService compensationService,
            WorkflowBindingResolver bindingResolver) {
        return new WorkflowOrchestrator(
                workflowEngine,
                engineContext,
                runRepository,
                definitionService,
                runManager,
                compensationService,
                bindingResolver);
    }
}
