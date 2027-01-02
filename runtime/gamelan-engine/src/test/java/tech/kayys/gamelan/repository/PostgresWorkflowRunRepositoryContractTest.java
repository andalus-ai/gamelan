package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.vertx.VertxContextSupport;
import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRecoveryLease;
import tech.kayys.gamelan.engine.repository.WorkflowRecoveryLeaseRepository;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;

@QuarkusTest
@io.quarkus.test.junit.TestProfile(PostgresWorkflowRunRepositoryTestProfile.class)
@QuarkusTestResource(value = PostgresWorkflowRunRepositoryTestResource.class, restrictToAnnotatedClass = true)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresWorkflowRunRepositoryContractTest implements WorkflowRunRepositoryContract {

    @Inject
    PostgresWorkflowRunRepository workflowRunRepository;

    @Inject
    PostgresWorkflowDefinitionRepository workflowDefinitionRepository;

    @Inject
    io.vertx.mutiny.sqlclient.Pool pgPool;

    @Inject
    WorkflowRecoveryLeaseRepository recoveryLeaseRepository;

    @BeforeEach
    void clearRepositoryTables() {
        await(() -> pgPool.query("""
                TRUNCATE TABLE workflow_callbacks,
                               execution_tokens,
                               workflow_recovery_leases,
                               workflow_runs,
                               workflow_definitions
                """).execute());
    }

    @Test
    void recoveryMutationRejectsStaleLeaseGeneration() {
        WorkflowDefinition definition = tenantDefinition(TenantId.of("tenant-recovery-fence"),
                "recovery-fence-definition");
        prepareWorkflowDefinition(definition);
        WorkflowRun run = WorkflowRun.create(definition.tenantId(), definition, Map.of());
        run.start();
        PostgresReactiveTestSupport.awaitInContext(() -> workflowRunRepository.persist(run));

        WorkflowRecoveryLease first = PostgresReactiveTestSupport.awaitInContext(() ->
                recoveryLeaseRepository.tryAcquireRecoveryLease(
                        "workflow-recovery", "engine-a", Duration.ofMinutes(1), java.time.Instant.now()));
        org.junit.jupiter.api.Assertions.assertTrue(first.acquired());

        WorkflowRecoveryLease second;
        PostgresReactiveTestSupport.awaitInContext(() -> recoveryLeaseRepository.releaseRecoveryLease(first));
        second = PostgresReactiveTestSupport.awaitInContext(() ->
                recoveryLeaseRepository.tryAcquireRecoveryLease(
                        "workflow-recovery", "engine-b", Duration.ofMinutes(1), java.time.Instant.now()));
        org.junit.jupiter.api.Assertions.assertTrue(second.acquired());
        org.junit.jupiter.api.Assertions.assertTrue(second.fencingToken() > first.fencingToken());

        AtomicBoolean staleActionInvoked = new AtomicBoolean();
        assertThrows(IllegalStateException.class, () -> PostgresReactiveTestSupport.awaitInContext(() ->
                workflowRunRepository.withRecoveryLeaseLock(run.getId(), definition.tenantId(), first, locked -> {
                    staleActionInvoked.set(true);
                    return Uni.createFrom().item("stale");
                })));
        assertFalse(staleActionInvoked.get(), "stale recovery generations must not enter the run mutation");

        assertEquals("current", PostgresReactiveTestSupport.awaitInContext(() ->
                workflowRunRepository.withRecoveryLeaseLock(run.getId(), definition.tenantId(), second,
                        locked -> Uni.createFrom().item("current"))));
    }

    @Test
    void updateAdvancesPersistenceRevisionOnceWithoutOverwritingEventSequence() {
        WorkflowDefinition definition = versionSeparationDefinition();
        prepareWorkflowDefinition(definition);
        WorkflowRun run = WorkflowRun.create(
                WorkflowRunRepositoryContract.CONTRACT_TENANT, definition, java.util.Map.of());
        PostgresReactiveTestSupport.awaitInContext(() -> workflowRunRepository.persist(run));

        long initialPersistenceRevision = run.getPersistenceRevision();
        run.start();
        run.startNode(WorkflowRunRepositoryContract.CONTRACT_NODE, 1);
        run.completeNode(WorkflowRunRepositoryContract.CONTRACT_NODE, 1, java.util.Map.of("result", "ok"));
        run.markEventsAsCommitted();
        long committedEventSequence = run.getEventSequence();

        PostgresReactiveTestSupport.awaitInContext(() -> workflowRunRepository.update(run));

        assertEquals(initialPersistenceRevision + 1, run.getPersistenceRevision());
        assertEquals(committedEventSequence, run.getEventSequence());

        WorkflowRun restored = PostgresReactiveTestSupport.awaitInContext(() -> workflowRunRepository.findById(run.getId(),
                WorkflowRunRepositoryContract.CONTRACT_TENANT));
        assertEquals(committedEventSequence, restored.getEventSequence());
        assertEquals(initialPersistenceRevision + 1, restored.getPersistenceRevision());
    }

    @Test
    void tenantBoundReadsLocksAndQueriesDoNotExposeAnotherTenantsRun() {
        TenantId tenantA = TenantId.of("tenant-a");
        TenantId tenantB = TenantId.of("tenant-b");
        WorkflowDefinition definitionA = tenantDefinition(tenantA, "tenant-a-definition");
        WorkflowDefinition definitionB = tenantDefinition(tenantB, "tenant-b-definition");
        prepareWorkflowDefinition(definitionA);
        prepareWorkflowDefinition(definitionB);
        WorkflowRun runA = WorkflowRun.create(tenantA, definitionA, Map.of("seed", "original"));
        // Start the run so its start node has a persisted PENDING execution to protect.
        runA.start();
        WorkflowRun runB = WorkflowRun.create(tenantB, definitionB, Map.of());

        await(() -> workflowRunRepository.persist(runA));
        await(() -> workflowRunRepository.persist(runB));

        assertEquals(runA.getId(), await(() -> workflowRunRepository.findById(runA.getId(), tenantA)).getId());
        assertNull(
                await(() -> workflowRunRepository.findById(runA.getId(), tenantB)),
                "a tenant-B lookup must not return tenant-A's run");
        assertNull(
                await(() -> workflowRunRepository.snapshot(runA.getId(), tenantB)),
                "a tenant-B snapshot lookup must not return tenant-A's snapshot");

        AtomicBoolean foreignLockActionInvoked = new AtomicBoolean();
        assertThrows(NoSuchElementException.class,
                () -> await(() -> workflowRunRepository.withLock(runA.getId(), tenantB, run -> {
                    foreignLockActionInvoked.set(true);
                    return Uni.createFrom().item(run);
                })),
                "a tenant-B lock must behave as not-found for tenant-A's run");
        assertFalse(foreignLockActionInvoked.get(),
                "the foreign tenant must never receive the locked run object");

        List<WorkflowRun> tenantBRuns = await(() -> workflowRunRepository.query(tenantB, null, null, 0, 20));
        assertEquals(List.of(runB.getId()), tenantBRuns.stream().map(WorkflowRun::getId).toList(),
                "tenant-scoped listing must exclude tenant-A's run");

        await(() -> workflowRunRepository.updateContextVariable(
                runA.getId(), tenantB, "seed", "tenant-b-write"));
        WorkflowRun unchanged = await(() -> workflowRunRepository.findById(runA.getId(), tenantA));
        assertEquals("original", unchanged.getContext().getVariable("seed"),
                "a tenant-B surgical update must not mutate tenant-A's run");

        await(() -> workflowRunRepository.updateContextVariable(
                runA.getId(), tenantA, "seed", "tenant-a-write"));
        WorkflowRun updated = await(() -> workflowRunRepository.findById(runA.getId(), tenantA));
        assertEquals("tenant-a-write", updated.getContext().getVariable("seed"),
                "the owning tenant must be able to update its own run");

        NodeExecutionSnapshot completed = new NodeExecutionSnapshot(
                WorkflowRunRepositoryContract.CONTRACT_NODE.value(),
                NodeExecutionStatus.COMPLETED.name(),
                1,
                java.time.Instant.now().minusSeconds(2),
                java.time.Instant.now(),
                null,
                Map.of("result", "ok"),
                null);
        await(() -> workflowRunRepository.updateNodeExecution(
                runA.getId(), tenantB, WorkflowRunRepositoryContract.CONTRACT_NODE, completed));
        WorkflowRun unchangedNode = await(() -> workflowRunRepository.findById(runA.getId(), tenantA));
        assertFalse(unchangedNode.getNodeExecution(WorkflowRunRepositoryContract.CONTRACT_NODE).getStatus()
                        == NodeExecutionStatus.COMPLETED,
                "a foreign tenant must not update node execution state");

        await(() -> workflowRunRepository.updateNodeExecution(
                runA.getId(), tenantA, WorkflowRunRepositoryContract.CONTRACT_NODE, completed));
        WorkflowRun updatedNode = await(() -> workflowRunRepository.findById(runA.getId(), tenantA));
        assertEquals(NodeExecutionStatus.COMPLETED,
                updatedNode.getNodeExecution(WorkflowRunRepositoryContract.CONTRACT_NODE).getStatus(),
                "the owning tenant must be able to update node execution state");
    }

    private WorkflowDefinition tenantDefinition(
            TenantId tenantId,
            String definitionId) {
        NodeDefinition node = new NodeDefinition(
                WorkflowRunRepositoryContract.CONTRACT_NODE,
                "tenant isolation contract node",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.none(),
                Duration.ZERO,
                false);
        return new WorkflowDefinition(
                WorkflowDefinitionId.of(definitionId),
                tenantId,
                definitionId,
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                List.of(node),
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());
    }

    private WorkflowDefinition versionSeparationDefinition() {
        NodeDefinition node = new NodeDefinition(
                WorkflowRunRepositoryContract.CONTRACT_NODE,
                "contract node",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.none(),
                Duration.ZERO,
                false);
        return new WorkflowDefinition(
                WorkflowDefinitionId.of("contract-run-version-separation"),
                WorkflowRunRepositoryContract.CONTRACT_TENANT,
                "contract-run-version-separation",
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                List.of(node),
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());
    }

    @Override
    public <T> T await(Supplier<Uni<T>> operation) {
        try {
            return VertxContextSupport.subscribeAndAwait(operation);
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (Throwable failure) {
            throw new IllegalStateException("Reactive repository test operation failed", failure);
        }
    }

    @Override
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        return PostgresReactiveTestSupport.withVertxContext(workflowRunRepository);
    }

    @Override
    public void prepareWorkflowDefinition(WorkflowDefinition definition) {
        PostgresReactiveTestSupport.awaitInContext(() -> workflowDefinitionRepository.save(definition, definition.tenantId()));
    }
}
