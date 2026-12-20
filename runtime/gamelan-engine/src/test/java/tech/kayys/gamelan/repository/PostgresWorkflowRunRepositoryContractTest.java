package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;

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

    @Test
    void updateAdvancesPersistenceRevisionOnceWithoutOverwritingEventSequence() {
        WorkflowDefinition definition = WorkflowRunRepositoryContract.workflowDefinition(
                "contract-run-version-separation", WorkflowRunRepositoryContract.CONTRACT_TENANT);
        prepareWorkflowDefinition(definition);
        WorkflowRun run = WorkflowRun.create(
                WorkflowRunRepositoryContract.CONTRACT_TENANT, definition, java.util.Map.of());
        workflowRunRepository.persist(run).await().indefinitely();

        long initialPersistenceRevision = run.getPersistenceRevision();
        run.start();
        run.startNode(WorkflowRunRepositoryContract.CONTRACT_NODE, 1);
        run.completeNode(WorkflowRunRepositoryContract.CONTRACT_NODE, 1, java.util.Map.of("result", "ok"));
        run.markEventsAsCommitted();
        long committedEventSequence = run.getEventSequence();

        workflowRunRepository.update(run).await().indefinitely();

        assertEquals(initialPersistenceRevision + 1, run.getPersistenceRevision());
        assertEquals(committedEventSequence, run.getEventSequence());

        WorkflowRun restored = workflowRunRepository.findById(run.getId(),
                WorkflowRunRepositoryContract.CONTRACT_TENANT).await().indefinitely();
        assertEquals(committedEventSequence, restored.getEventSequence());
        assertEquals(initialPersistenceRevision + 1, restored.getPersistenceRevision());
    }

    @Override
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        return workflowRunRepository;
    }

    @Override
    public void prepareWorkflowDefinition(WorkflowDefinition definition) {
        workflowDefinitionRepository.save(definition, definition.tenantId()).await().indefinitely();
    }
}
