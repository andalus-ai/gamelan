package tech.kayys.gamelan.engine.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.error.ErrorSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class DueNodeWaitTest {

    @Test
    void discoversOnlyWaitingNodesWhoseDeadlineHasElapsedInStableOrder() {
        TenantId tenant = TenantId.of("tenant-a");
        WorkflowRunId run = WorkflowRunId.of("run-a");
        Instant now = Instant.parse("2026-12-14T10:00:00Z");

        Map<String, NodeExecutionSnapshot> snapshots = Map.of(
                "future", snapshot("future", "WAITING", 1, now.plusSeconds(1)),
                "no-deadline", snapshot("no-deadline", "WAITING", 1, null),
                "running", snapshot("running", "RUNNING", 1, now.minusSeconds(10)),
                "due-z", snapshot("due-z", "WAITING", 3, now),
                "due-a", snapshot("due-a", "WAITING", 2, now.minusSeconds(1)));

        var due = DueNodeWait.fromSnapshots(tenant, run, snapshots, now);

        assertEquals(2, due.size());
        assertEquals("due-a", due.get(0).nodeId().value());
        assertEquals(2, due.get(0).attempt());
        assertEquals("due-z", due.get(1).nodeId().value());
        assertEquals(3, due.get(1).attempt());
        assertEquals(tenant, due.get(0).tenantId());
        assertEquals(run, due.get(0).runId());
    }

    private NodeExecutionSnapshot snapshot(String nodeId, String status, int attempt, Instant deadline) {
        return new NodeExecutionSnapshot(
                nodeId, status, attempt, null, null, null, Map.of(), (ErrorSnapshot) null, deadline);
    }
}
