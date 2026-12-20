package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;

class PostgresNodeFailureTransitionCoordinatorTest {

    private static final String FINGERPRINT = "a".repeat(64);

    @Test
    void acceptsConsistentTenantScopedTransitionCommand() {
        assertDoesNotThrow(() -> PostgresNodeFailureTransitionCoordinator.validate(command(
                "tenant-1", "run-1", "tenant-1", "run-1", 4L)));
    }

    @Test
    void rejectsSnapshotFromDifferentTenantOrRun() {
        assertThrows(IllegalArgumentException.class, () -> PostgresNodeFailureTransitionCoordinator.validate(
                command("tenant-1", "run-1", "tenant-2", "run-1", 4L)));
        assertThrows(IllegalArgumentException.class, () -> PostgresNodeFailureTransitionCoordinator.validate(
                command("tenant-1", "run-1", "tenant-1", "run-2", 4L)));
    }

    @Test
    void rejectsWakeupForDifferentTenantOrRun() {
        assertThrows(IllegalArgumentException.class, () -> PostgresNodeFailureTransitionCoordinator.validate(
                command("tenant-1", "run-1", "tenant-1", "run-1", 4L,
                        "tenant-2", "run-1")));
        assertThrows(IllegalArgumentException.class, () -> PostgresNodeFailureTransitionCoordinator.validate(
                command("tenant-1", "run-1", "tenant-1", "run-1", 4L,
                        "tenant-1", "run-2")));
    }

    @Test
    void rejectsSnapshotVersionThatDiffersFromExpectedVersion() {
        assertThrows(IllegalArgumentException.class, () -> PostgresNodeFailureTransitionCoordinator.validate(
                command("tenant-1", "run-1", "tenant-1", "run-1", 3L)));
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            String operationTenant,
            String operationRun,
            String snapshotTenant,
            String snapshotRun,
            long snapshotVersion) {
        return command(operationTenant, operationRun, snapshotTenant, snapshotRun, snapshotVersion,
                operationTenant, operationRun);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            String operationTenant,
            String operationRun,
            String snapshotTenant,
            String snapshotRun,
            long snapshotVersion,
            String wakeupTenant,
            String wakeupRun) {
        WorkflowRunEntity snapshot = new WorkflowRunEntity();
        snapshot.setTenantId(snapshotTenant);
        snapshot.setRunId(snapshotRun);
        snapshot.setPersistenceRevision(snapshotVersion);
        snapshot.setStatus(tech.kayys.gamelan.engine.run.RunStatus.RUNNING);
        snapshot.setNodeExecutions(java.util.Map.of(
                "node-1", new NodeExecutionSnapshot("node-1", "FAILED", 1,
                        null, null, null, java.util.Map.of(), null)));

        var operation = new PostgresNodeFailureOperationLedger.OperationRequest(
                new PostgresNodeFailureOperationLedger.OperationKey(
                        operationTenant, operationRun, "failure-key"),
                "node-1", 1, FINGERPRINT);

        return new PostgresNodeFailureTransitionCoordinator.FailureTransition(
                operation,
                snapshot,
                4L,
                List.of(),
                new WorkflowRunUpdateEvent(wakeupRun, wakeupTenant, "node-failed"));
    }
}
