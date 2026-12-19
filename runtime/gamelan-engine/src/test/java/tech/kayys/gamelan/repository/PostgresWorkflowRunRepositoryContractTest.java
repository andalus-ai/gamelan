package tech.kayys.gamelan.repository;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;

@QuarkusTest
@QuarkusTestResource(PostgresWorkflowRunRepositoryTestResource.class)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresWorkflowRunRepositoryContractTest implements WorkflowRunRepositoryContract {

    @Inject
    PostgresWorkflowRunRepository workflowRunRepository;

    @Inject
    PostgresWorkflowDefinitionRepository workflowDefinitionRepository;

    @Inject
    io.vertx.mutiny.sqlclient.Pool pgPool;

    @BeforeEach
    void clearRepositoryTables() {
        pgPool.query("""
                TRUNCATE TABLE workflow_callbacks,
                               execution_tokens,
                               workflow_runs,
                               workflow_definitions
                """).execute().await().indefinitely();
    }

    @Override
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        prepareWorkflowDefinition(definition);
        return workflowRunRepository;
    }

    @Override
    public void prepareWorkflowDefinition(WorkflowDefinition definition) {
        workflowDefinitionRepository.save(definition, definition.tenantId()).await().indefinitely();
    }
}
