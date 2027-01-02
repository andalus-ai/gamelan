package tech.kayys.gamelan.runtime.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRecoveryLease;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunCursorQueryContract;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;

class FileWorkflowRunRepositoryContractTest implements WorkflowRunRepositoryContract, WorkflowRunCursorQueryContract {

    @TempDir
    Path temporaryDirectory;

    @Test
    void tenantBoundPartialUpdates_cannotMutateAnotherTenantsRun() {
        TenantId tenantA = TenantId.of("tenant-a");
        TenantId tenantB = TenantId.of("tenant-b");
        WorkflowDefinition definition = definition(tenantA);
        WorkflowRunRepository repository = newWorkflowRunRepository(definition);
        NodeId nodeId = NodeId.of("node-1");
        WorkflowRun run = WorkflowRun.create(tenantA, definition, Map.of("seed", "original"));
        run.start();
        repository.persist(run).await().indefinitely();

        NodeExecutionSnapshot completed = new NodeExecutionSnapshot(
                nodeId.value(),
                NodeExecutionStatus.COMPLETED.name(),
                1,
                Instant.now().minusSeconds(2),
                Instant.now(),
                null,
                Map.of("result", "ok"),
                null);

        repository.updateContextVariable(run.getId(), tenantB, "seed", "foreign-write").await().indefinitely();
        repository.updateNodeExecution(run.getId(), tenantB, nodeId, completed).await().indefinitely();

        WorkflowRun unchanged = repository.findById(run.getId(), tenantA).await().indefinitely();
        assertEquals("original", unchanged.getContext().getVariable("seed"));
        assertFalse(NodeExecutionStatus.COMPLETED == unchanged.getNodeExecution(nodeId).getStatus());

        repository.updateContextVariable(run.getId(), tenantA, "seed", "owner-write").await().indefinitely();
        repository.updateNodeExecution(run.getId(), tenantA, nodeId, completed).await().indefinitely();

        WorkflowRun updated = repository.findById(run.getId(), tenantA).await().indefinitely();
        assertEquals("owner-write", updated.getContext().getVariable("seed"));
        assertEquals(NodeExecutionStatus.COMPLETED, updated.getNodeExecution(nodeId).getStatus());
    }

    @Test
    void recoveryMutationRejectsStaleLeaseGeneration() throws IOException {
        TenantId tenantId = TenantId.of("tenant-recovery-fence");
        WorkflowDefinition definition = definition(tenantId);
        InMemoryWorkflowDefinitionRepository definitions = new InMemoryWorkflowDefinitionRepository();
        definitions.save(definition, tenantId).await().indefinitely();
        Path root = Files.createTempDirectory(temporaryDirectory, "recovery-fence-");
        FileWorkflowRunRepository repository = new FileWorkflowRunRepository(root, definitions);
        FileWorkflowRecoveryLeaseRepository leases = new FileWorkflowRecoveryLeaseRepository(root);

        WorkflowRun run = WorkflowRun.create(tenantId, definition, Map.of());
        run.start();
        repository.persist(run).await().indefinitely();

        Instant now = Instant.now();
        WorkflowRecoveryLease first = leases.tryAcquireRecoveryLease(
                "workflow-recovery", "engine-a", Duration.ofMinutes(1), now).await().indefinitely();
        assertTrue(first.acquired());

        AtomicBoolean staleActionInvoked = new AtomicBoolean();
        repository.withRecoveryLeaseLock(run.getId(), tenantId, first, locked -> {
            assertEquals(run.getId(), locked.getId());
            return io.smallrye.mutiny.Uni.createFrom().item("guarded");
        }).await().indefinitely();

        leases.releaseRecoveryLease(first).await().indefinitely();
        WorkflowRecoveryLease second = leases.tryAcquireRecoveryLease(
                "workflow-recovery", "engine-b", Duration.ofMinutes(1), Instant.now())
                .await().indefinitely();
        assertTrue(second.acquired());
        assertTrue(second.fencingToken() > first.fencingToken());

        assertThrows(IllegalStateException.class, () -> repository.withRecoveryLeaseLock(
                run.getId(), tenantId, first, locked -> {
                    staleActionInvoked.set(true);
                    return io.smallrye.mutiny.Uni.createFrom().item("stale");
                }).await().indefinitely());
        assertFalse(staleActionInvoked.get(), "stale recovery generations must not enter the run mutation");

        assertEquals("current", repository.withRecoveryLeaseLock(
                run.getId(), tenantId, second, locked -> io.smallrye.mutiny.Uni.createFrom().item("current"))
                .await().indefinitely());
    }

    private static WorkflowDefinition definition(TenantId tenantId) {
        NodeId nodeId = NodeId.of("node-1");
        NodeDefinition node = new NodeDefinition(
                nodeId,
                "node-1",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.none(),
                Duration.ZERO,
                false);
        return new WorkflowDefinition(
                WorkflowDefinitionId.of("wf-1"),
                tenantId,
                "test-workflow",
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
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        InMemoryWorkflowDefinitionRepository definitions = new InMemoryWorkflowDefinitionRepository();
        definitions.save(definition, definition.tenantId()).await().indefinitely();

        try {
            Path repositoryDirectory = Files.createTempDirectory(
                    temporaryDirectory, "workflow-run-repository-");
            return new FileWorkflowRunRepository(repositoryDirectory, definitions);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to create file repository test directory", error);
        }
    }
}
