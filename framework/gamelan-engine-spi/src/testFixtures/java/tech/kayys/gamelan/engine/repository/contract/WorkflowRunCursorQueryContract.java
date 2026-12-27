package tech.kayys.gamelan.engine.repository.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryPage;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunSnapshot;

/** Shared conformance tests for tenant-scoped, keyset-based workflow-run queries. */
public interface WorkflowRunCursorQueryContract {

    TenantId CURSOR_QUERY_TENANT = TenantId.of("cursor-contract-tenant");
    TenantId CURSOR_QUERY_OTHER_TENANT = TenantId.of("cursor-contract-other-tenant");

    WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition);

    static WorkflowDefinition cursorQueryDefinition() {
        return cursorQueryDefinition(CURSOR_QUERY_TENANT);
    }

    /** The same definition (identical id and shape) owned by {@code tenant}. */
    static WorkflowDefinition cursorQueryDefinition(TenantId tenant) {
        NodeId nodeId = NodeId.of("cursor-contract-node");
        NodeDefinition node = new NodeDefinition(nodeId, "cursor contract node", NodeType.TASK, "local",
                Map.of(), List.of(), List.of(), RetryPolicy.none(), Duration.ZERO, false);
        return new WorkflowDefinition(WorkflowDefinitionId.of("cursor-contract-definition"),
                tenant, "cursor-contract-definition", "1.0.0", null, WorkflowMode.FLOW,
                List.of(node), Map.of(), Map.of(), null, RetryPolicy.none(), CompensationPolicy.disabled());
    }

    @Test
    default void workflowRunCursorQueryContract_traversesFilteredTenantRunsInStableOrder() {
        WorkflowDefinition definition = cursorQueryDefinition();
        WorkflowRunRepository repository = newWorkflowRunRepository(definition);

        Instant sharedCreatedAt = Instant.parse("2026-01-02T03:04:05.123456Z");
        WorkflowRun first = runningRun(definition, CURSOR_QUERY_TENANT, "cursor-run-a", sharedCreatedAt);
        WorkflowRun second = runningRun(definition, CURSOR_QUERY_TENANT, "cursor-run-b", sharedCreatedAt);
        WorkflowRun third = runningRun(definition, CURSOR_QUERY_TENANT, "cursor-run-c", sharedCreatedAt);
        WorkflowRun notRunning = WorkflowRun.create(CURSOR_QUERY_TENANT, definition, Map.of());

        repository.persist(first).await().indefinitely();
        repository.persist(second).await().indefinitely();
        repository.persist(third).await().indefinitely();
        repository.persist(notRunning).await().indefinitely();

        List<WorkflowRun> expected = List.of(first, second, third).stream()
                .sorted(Comparator.comparing(run -> run.getId().value(), Comparator.reverseOrder()))
                .toList();

        List<WorkflowRun> actual = new ArrayList<>();
        WorkflowRunQueryCursor cursor = null;
        boolean hasMore;
        do {
            WorkflowRunQueryPage page = repository.query(
                    CURSOR_QUERY_TENANT, definition.id(), RunStatus.RUNNING, cursor, 1)
                    .await().indefinitely();

            assertEquals(1, page.runs().size(), "each page must respect the requested size");
            actual.addAll(page.runs());
            hasMore = page.hasMore();
            if (hasMore) {
                assertNotNull(page.nextCursor(), "a non-terminal page must provide a continuation cursor");
                cursor = page.nextCursor();
            } else {
                assertNull(page.nextCursor(), "a terminal page must not provide a continuation cursor");
            }
        } while (hasMore);

        assertEquals(expected.stream().map(WorkflowRun::getId).toList(),
                actual.stream().map(WorkflowRun::getId).toList(),
                "cursor traversal must preserve createdAt DESC, runId DESC ordering");
        assertEquals(actual.size(), actual.stream().map(WorkflowRun::getId).distinct().count(),
                "cursor traversal must not return a run more than once");
        assertFalse(actual.stream().anyMatch(run -> !CURSOR_QUERY_TENANT.equals(run.getTenantId())),
                "cursor traversal must remain tenant-scoped");
        assertTrue(actual.stream().allMatch(run -> RunStatus.RUNNING == run.getStatus()),
                "status filtering must be applied on every page");
        assertEquals(3, actual.size(), "runs outside the status filter must be excluded");

        WorkflowRunQueryPage otherTenantPage = repository.query(
                CURSOR_QUERY_OTHER_TENANT, definition.id(), RunStatus.RUNNING, null, 1)
                .await().indefinitely();
        assertTrue(otherTenantPage.runs().isEmpty(), "a different tenant must not see this tenant's runs");
    }

    private static WorkflowRun runningRun(
            WorkflowDefinition definition,
            TenantId tenantId,
            String runId,
            Instant createdAt) {
        WorkflowRunSnapshot snapshot = new WorkflowRunSnapshot(
                WorkflowRunId.of(runId),
                tenantId,
                definition.id(),
                definition.version(),
                RunStatus.RUNNING,
                Map.of(),
                Map.of(),
                List.of(),
                null,
                Map.of(),
                null,
                createdAt,
                createdAt,
                null,
                0);
        return WorkflowRun.restore(snapshot, definition);
    }
}
