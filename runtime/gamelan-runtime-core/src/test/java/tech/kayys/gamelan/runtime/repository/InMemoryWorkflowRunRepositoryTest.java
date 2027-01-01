package tech.kayys.gamelan.runtime.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.callback.CallbackRegistration;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.repository.DueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.DueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunRecoveryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunRecoveryPage;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunCursorQueryContract;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class InMemoryWorkflowRunRepositoryTest implements WorkflowRunRepositoryContract, WorkflowRunCursorQueryContract {

    private static final TenantId TENANT = TenantId.of("tenant-1");
    private static final NodeId NODE_ID = NodeId.of("node-1");

    @Override
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        return new InMemoryWorkflowRunRepository();
    }

    @Test
    void withLock_failsWhenRunIsMissing() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();

        assertThrows(NoSuchElementException.class, () -> repository
                .withLock(WorkflowRunId.of("missing"), run -> Uni.createFrom().item(run))
                .await()
                .indefinitely());
    }

    @Test
    void updateContextVariable_mutatesRunContext() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRun run = WorkflowRun.create(TENANT, definition(), Map.of("initial", "value"));
        repository.persist(run).await().indefinitely();

        repository.updateContextVariable(run.getId(), "next", 42).await().indefinitely();

        WorkflowRun restored = repository.findById(run.getId(), TENANT).await().indefinitely();
        assertEquals("value", restored.getContext().getVariable("initial"));
        assertEquals(42, restored.getContext().getVariable("next"));
    }

    @Test
    void updateNodeExecution_mutatesExistingNodeExecution() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRun run = WorkflowRun.create(TENANT, definition(), Map.of());
        run.start();
        repository.persist(run).await().indefinitely();

        Instant startedAt = Instant.now().minusSeconds(5);
        Instant completedAt = Instant.now();
        repository.updateNodeExecution(run.getId(), NODE_ID, new NodeExecutionSnapshot(
                NODE_ID.value(),
                NodeExecutionStatus.COMPLETED.name(),
                1,
                startedAt,
                completedAt,
                null,
                Map.of("result", "ok"),
                null)).await().indefinitely();

        WorkflowRun restored = repository.findById(run.getId(), TENANT).await().indefinitely();
        assertEquals(NodeExecutionStatus.COMPLETED, restored.getNodeExecution(NODE_ID).getStatus());
        assertEquals(startedAt, restored.getNodeExecution(NODE_ID).getStartedAt());
        assertEquals(completedAt, restored.getNodeExecution(NODE_ID).getCompletedAt());
        assertEquals("ok", restored.getNodeExecution(NODE_ID).getOutput().get("result"));
    }

    @Test
    void tenantBoundPartialUpdates_cannotMutateAnotherTenantsRun() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        TenantId otherTenant = TenantId.of("tenant-2");
        WorkflowRun run = WorkflowRun.create(TENANT, definition(), Map.of("seed", "original"));
        run.start();
        repository.persist(run).await().indefinitely();

        NodeExecutionSnapshot completed = new NodeExecutionSnapshot(
                NODE_ID.value(),
                NodeExecutionStatus.COMPLETED.name(),
                1,
                Instant.now().minusSeconds(2),
                Instant.now(),
                null,
                Map.of("result", "ok"),
                null);

        repository.updateContextVariable(run.getId(), otherTenant, "seed", "foreign-write")
                .await().indefinitely();
        repository.updateNodeExecution(run.getId(), otherTenant, NODE_ID, completed)
                .await().indefinitely();

        WorkflowRun unchanged = repository.findById(run.getId(), TENANT).await().indefinitely();
        assertEquals("original", unchanged.getContext().getVariable("seed"));
        assertFalse(NodeExecutionStatus.COMPLETED == unchanged.getNodeExecution(NODE_ID).getStatus());

        repository.updateContextVariable(run.getId(), TENANT, "seed", "owner-write").await().indefinitely();
        repository.updateNodeExecution(run.getId(), TENANT, NODE_ID, completed).await().indefinitely();

        WorkflowRun updated = repository.findById(run.getId(), TENANT).await().indefinitely();
        assertEquals("owner-write", updated.getContext().getVariable("seed"));
        assertEquals(NodeExecutionStatus.COMPLETED, updated.getNodeExecution(NODE_ID).getStatus());
    }

    @Test
    void query_withCursorTraversesTenantScopedRunsWithoutDuplicates() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        TenantId otherTenant = TenantId.of("tenant-2");
        WorkflowRun first = WorkflowRun.create(TENANT, definition(), Map.of());
        WorkflowRun second = WorkflowRun.create(TENANT, definition(), Map.of());
        WorkflowRun third = WorkflowRun.create(TENANT, definition(), Map.of());
        WorkflowRun foreign = WorkflowRun.create(otherTenant, definition(otherTenant), Map.of());

        repository.persist(first).await().indefinitely();
        repository.persist(second).await().indefinitely();
        repository.persist(third).await().indefinitely();
        repository.persist(foreign).await().indefinitely();

        var firstPage = repository.query(TENANT, null, null, null, 2).await().indefinitely();
        assertEquals(2, firstPage.runs().size());
        assertTrue(firstPage.hasMore());
        assertTrue(firstPage.nextCursor() != null);

        var secondPage = repository.query(TENANT, null, null, firstPage.nextCursor(), 2)
                .await().indefinitely();
        assertEquals(1, secondPage.runs().size());
        assertFalse(secondPage.hasMore());
        assertTrue(secondPage.nextCursor() == null);

        List<String> actual = java.util.stream.Stream.concat(
                firstPage.runs().stream(), secondPage.runs().stream())
                .map(run -> run.getId().value())
                .toList();
        assertEquals(3, actual.size());
        assertEquals(3, actual.stream().distinct().count());
        assertFalse(actual.contains(foreign.getId().value()));
    }

    @Test
    void query_withCursorRejectsNonPositivePageSize() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        assertThrows(IllegalArgumentException.class, () -> repository
                .query(TENANT, null, null, null, 0)
                .await().indefinitely());
    }

    @Test
    void queryActiveRunsForRecovery_returnsActiveRunsAcrossTenants() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRun running = WorkflowRun.create(TENANT, definition(), Map.of());
        running.start();
        WorkflowRun suspended = WorkflowRun.create(TENANT, definition(), Map.of());
        suspended.start();
        suspended.suspend("waiting", NODE_ID);
        WorkflowRun completed = WorkflowRun.create(TENANT, definition(), Map.of());
        completed.start();
        completed.completeNode(NODE_ID, 1, Map.of());

        repository.persist(running).await().indefinitely();
        repository.persist(suspended).await().indefinitely();
        repository.persist(completed).await().indefinitely();

        List<WorkflowRun> runs = repository.queryActiveRunsForRecovery(0, 10).await().indefinitely();

        List<String> expectedIds = List.of(running, suspended).stream()
                .map(run -> run.getId().value())
                .sorted()
                .toList();
        assertEquals(expectedIds, runs.stream().map(run -> run.getId().value()).toList());
    }

    @Test
    void scanActiveRunsForRecovery_usesCursorAcrossActiveRuns() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRun first = WorkflowRun.create(TENANT, definition(), Map.of());
        first.start();
        WorkflowRun second = WorkflowRun.create(TENANT, definition(), Map.of());
        second.start();

        repository.persist(first).await().indefinitely();
        repository.persist(second).await().indefinitely();

        WorkflowRunRecoveryPage firstPage = repository
                .scanActiveRunsForRecovery(WorkflowRunRecoveryCursor.start(), 1)
                .await()
                .indefinitely();
        WorkflowRunRecoveryPage secondPage = repository
                .scanActiveRunsForRecovery(firstPage.nextCursor(), 1)
                .await()
                .indefinitely();
        WorkflowRunRecoveryPage terminalPage = repository
                .scanActiveRunsForRecovery(secondPage.nextCursor(), 1)
                .await()
                .indefinitely();

        List<String> expectedIds = List.of(first, second).stream()
                .map(run -> run.getId().value())
                .sorted()
                .toList();
        assertEquals(List.of(expectedIds.get(0)), firstPage.runs().stream()
                .map(run -> run.getId().value())
                .toList());
        assertTrue(firstPage.hasMore());
        assertEquals(List.of(expectedIds.get(1)), secondPage.runs().stream()
                .map(run -> run.getId().value())
                .toList());
        assertFalse(secondPage.hasMore());
        assertTrue(terminalPage.runs().isEmpty());
        assertFalse(terminalPage.hasMore());
    }

    @Test
    void scanDueNodeWaits_keepsKeysetPositionWhenEarlierRunLeavesActiveSet() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        Instant deadline = Instant.parse("2026-01-01T00:00:00Z");
        WorkflowRun first = waitingRun(deadline);
        WorkflowRun second = waitingRun(deadline);
        WorkflowRun third = waitingRun(deadline);
        repository.persist(first).await().indefinitely();
        repository.persist(second).await().indefinitely();
        repository.persist(third).await().indefinitely();

        List<WorkflowRun> ordered = List.of(first, second, third).stream()
                .sorted(java.util.Comparator.comparing(run -> run.getId().value()))
                .toList();
        WorkflowRun firstScanned = ordered.getFirst();
        WorkflowRun secondScanned = ordered.get(1);

        DueNodeWaitPage firstPage = repository
                .scanDueNodeWaits(TENANT, deadline, DueNodeWaitCursor.start(), 1)
                .await().indefinitely();
        assertEquals(firstScanned.getId().value(), firstPage.waits().getFirst().runId().value());
        assertTrue(firstPage.hasMore());

        repository.withLock(firstScanned.getId(), TENANT, run -> {
            run.expireWaitingNode(NODE_ID, 1, deadline);
            return Uni.createFrom().item(Boolean.TRUE);
        }).await().indefinitely();

        DueNodeWaitPage secondPage = repository
                .scanDueNodeWaits(TENANT, deadline, firstPage.nextCursor(), 1)
                .await().indefinitely();
        assertEquals(secondScanned.getId().value(), secondPage.waits().getFirst().runId().value());
    }

    private static WorkflowRun waitingRun(Instant deadline) {
        return waitingRun(TENANT, deadline);
    }

    private static WorkflowRun waitingRun(TenantId tenantId, Instant deadline) {
        WorkflowRun run = WorkflowRun.create(tenantId, definition(tenantId), Map.of());
        run.start();
        run.startNode(NODE_ID, 1);
        run.waitNode(NODE_ID, 1, deadline);
        return run;
    }

    @Test
    void globalDueWaitScanPagesAcrossTenantsAndSurvivesEarlierRunExpiry() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        Instant deadline = Instant.parse("2026-01-01T00:00:00Z");
        TenantId tenantA = TenantId.of("tenant-a");
        TenantId tenantB = TenantId.of("tenant-b");
        TenantId tenantC = TenantId.of("tenant-c");
        WorkflowRun runA = waitingRun(tenantA, deadline);
        WorkflowRun runB = waitingRun(tenantB, deadline);
        WorkflowRun runC = waitingRun(tenantC, deadline);
        repository.persist(runA).await().indefinitely();
        repository.persist(runB).await().indefinitely();
        repository.persist(runC).await().indefinitely();

        GlobalDueNodeWaitPage firstPage = repository
                .scanDueNodeWaits(deadline, GlobalDueNodeWaitCursor.start(), 1)
                .await().indefinitely();
        assertEquals(tenantA, firstPage.waits().getFirst().tenantId());
        assertTrue(firstPage.hasMore());

        repository.withLock(runA.getId(), tenantA, run -> {
            run.expireWaitingNode(NODE_ID, 1, deadline);
            return Uni.createFrom().item(Boolean.TRUE);
        }).await().indefinitely();

        GlobalDueNodeWaitPage secondPage = repository
                .scanDueNodeWaits(deadline, firstPage.nextCursor(), 1)
                .await().indefinitely();
        assertEquals(tenantB, secondPage.waits().getFirst().tenantId());
        assertTrue(secondPage.hasMore());

        GlobalDueNodeWaitPage thirdPage = repository
                .scanDueNodeWaits(deadline, secondPage.nextCursor(), 1)
                .await().indefinitely();
        assertEquals(tenantC, thirdPage.waits().getFirst().tenantId());
        assertFalse(thirdPage.hasMore());
    }

    @Test
    void tokensAndCallbacks_rejectExpiredEntriesAndKeepFreshEntries() {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRunId runId = WorkflowRunId.of("run-1");

        ExecutionToken expiredToken = new ExecutionToken("expired-token", runId, NODE_ID, 1,
                Instant.now().minusSeconds(1));
        ExecutionToken staleToken = new ExecutionToken("stale-token", runId, NODE_ID, 1,
                Instant.now().minusSeconds(1));
        ExecutionToken freshToken = new ExecutionToken("fresh-token", runId, NODE_ID, 1,
                Instant.now().plusSeconds(60));

        repository.storeToken(expiredToken).await().indefinitely();
        assertFalse(repository.validateToken(expiredToken).await().indefinitely());
        assertFalse(repository.validateToken(null).await().indefinitely());

        repository.storeToken(staleToken).await().indefinitely();
        repository.storeToken(freshToken).await().indefinitely();
        assertFalse(repository.validateToken(staleToken).await().indefinitely());
        assertTrue(repository.validateToken(freshToken).await().indefinitely());
        assertTrue(repository.validateToken(new ExecutionToken(
                freshToken.value(),
                runId,
                TenantId.of("tenant-2"),
                NODE_ID,
                1,
                freshToken.expiresAt())).await().indefinitely());

        ExecutionToken tenantToken = new ExecutionToken("tenant-token", runId, TENANT, NODE_ID, 1,
                Instant.now().plusSeconds(60));
        repository.storeToken(tenantToken).await().indefinitely();
        assertTrue(repository.validateToken(tenantToken).await().indefinitely());
        assertFalse(repository.validateToken(new ExecutionToken(
                tenantToken.value(),
                runId,
                TenantId.of("tenant-2"),
                NODE_ID,
                1,
                tenantToken.expiresAt())).await().indefinitely());

        CallbackRegistration expiredCallback = callback("expired-callback-token", runId, -1);
        CallbackRegistration staleCallback = callback("stale-callback-token", runId, -1);
        CallbackRegistration freshCallback = callback("fresh-callback-token", runId, 60);

        repository.storeCallback(expiredCallback).await().indefinitely();
        assertFalse(repository.validateCallback(runId, expiredCallback.callbackToken()).await().indefinitely());
        assertFalse(repository.validateCallback(runId, null).await().indefinitely());
        assertFalse(repository.validateCallback(runId, " ").await().indefinitely());

        repository.storeCallback(staleCallback).await().indefinitely();
        repository.storeCallback(freshCallback).await().indefinitely();
        assertFalse(repository.validateCallback(runId, staleCallback.callbackToken()).await().indefinitely());
        assertFalse(repository.validateCallback(WorkflowRunId.of("other-run"), freshCallback.callbackToken())
                .await().indefinitely());
        assertTrue(repository.validateCallback(runId, freshCallback.callbackToken()).await().indefinitely());

        CallbackRegistration tenantCallback = new CallbackRegistration(
                "tenant-callback-token",
                runId,
                TENANT,
                NODE_ID,
                "http://localhost/callback",
                Instant.now().plusSeconds(60));
        repository.storeCallback(tenantCallback).await().indefinitely();
        assertTrue(repository.validateCallback(runId, TENANT, tenantCallback.callbackToken()).await().indefinitely());
        assertFalse(repository.validateCallback(runId, TenantId.of("tenant-2"), tenantCallback.callbackToken())
                .await().indefinitely());
        assertTrue(repository.validateCallback(runId, tenantCallback.callbackToken()).await().indefinitely());
    }

    private static WorkflowDefinition definition() {
        return definition(TENANT);
    }

    private static WorkflowDefinition definition(TenantId tenantId) {
        return new WorkflowDefinition(
                WorkflowDefinitionId.of("wf-1"),
                tenantId,
                "test-workflow",
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                List.of(node()),
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());
    }

    private static NodeDefinition node() {
        return new NodeDefinition(
                NODE_ID,
                "node-1",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.none(),
                Duration.ZERO,
                false);
    }

    private static CallbackRegistration callback(String token, WorkflowRunId runId, long expiresInSeconds) {
        return new CallbackRegistration(token, runId, NODE_ID, "http://localhost/callback",
                Instant.now().plusSeconds(expiresInSeconds));
    }

    @Test
    void lockedAndPlainReads_workWhenSubscribedFromAThreadThatMustNotBlock() throws Exception {
        InMemoryWorkflowRunRepository repository = new InMemoryWorkflowRunRepository();
        WorkflowRun run = WorkflowRun.create(TENANT, definition(), Map.of());
        repository.persist(run).await().indefinitely();

        String worker = EventLoopProbe.run(() -> repository.withLock(run.getId(),
                r -> Uni.createFrom().item(Thread.currentThread().getName())));
        assertFalse(worker.startsWith(EventLoopProbe.LOOP), "the action ran on a worker thread, not on the event loop: " + worker);
    }
}
