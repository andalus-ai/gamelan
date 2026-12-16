package tech.kayys.gamelan.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.SystemClock;
import tech.kayys.gamelan.engine.repository.DueNodeWait;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;

class NodeWaitDeadlineRecoveryServiceTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final TenantId TENANT = TenantId.of("tenant-a");
    private static final WorkflowRunId RUN_ID = WorkflowRunId.of("run-1");
    private static final NodeId NODE_ID = NodeId.of("node-1");

    @Test
    void runBatchProcessesCandidatesSequentiallyAndReturnsCursorWhenMorePagesRemain() {
        WorkflowRunRepository repository = mock(WorkflowRunRepository.class);
        WorkflowRunManager manager = mock(WorkflowRunManager.class);
        SystemClock clock = mock(SystemClock.class);
        NodeWaitDeadlineRecoveryService service = new NodeWaitDeadlineRecoveryService();
        service.runRepository = repository;
        service.runManager = manager;
        service.clock = clock;

        DueNodeWait candidate = new DueNodeWait(TENANT, RUN_ID, NODE_ID, 1, NOW);
        DueNodeWaitCursor nextCursor = new DueNodeWaitCursor("tenant-a", "run-1");
        when(clock.now()).thenReturn(NOW);
        when(repository.scanDueNodeWaits(NOW, DueNodeWaitCursor.start(), 5))
                .thenReturn(Uni.createFrom().item(new DueNodeWaitPage(List.of(candidate), nextCursor, true)));
        when(manager.expireWaitingNode(candidate, NOW)).thenReturn(Uni.createFrom().item(true));

        NodeWaitDeadlineRecoveryService.SweepResult result = service
                .runBatch(DueNodeWaitCursor.start(), 5, 1)
                .await().indefinitely();

        assertEquals(1, result.expiredWaits());
        assertEquals(1, result.pagesScanned());
        assertEquals(nextCursor, result.nextCursor());
        assertTrue(result.hasMore());
        verify(manager).expireWaitingNode(candidate, NOW);
    }

    @Test
    void runBatchResetsCursorAfterFinalPageAndCountsOnlyCommittedExpiries() {
        WorkflowRunRepository repository = mock(WorkflowRunRepository.class);
        WorkflowRunManager manager = mock(WorkflowRunManager.class);
        SystemClock clock = mock(SystemClock.class);
        NodeWaitDeadlineRecoveryService service = new NodeWaitDeadlineRecoveryService();
        service.runRepository = repository;
        service.runManager = manager;
        service.clock = clock;

        DueNodeWait candidate = new DueNodeWait(TENANT, RUN_ID, NODE_ID, 1, NOW);
        DueNodeWaitCursor cursor = new DueNodeWaitCursor("tenant-a", "run-0");
        when(clock.now()).thenReturn(NOW);
        when(repository.scanDueNodeWaits(NOW, cursor, 10))
                .thenReturn(Uni.createFrom().item(new DueNodeWaitPage(List.of(candidate), cursor, false)));
        when(manager.expireWaitingNode(candidate, NOW)).thenReturn(Uni.createFrom().item(false));

        NodeWaitDeadlineRecoveryService.SweepResult result = service
                .runBatch(cursor, 10, 3)
                .await().indefinitely();

        assertEquals(0, result.expiredWaits());
        assertEquals(1, result.pagesScanned());
        assertEquals(DueNodeWaitCursor.start(), result.nextCursor());
        assertFalse(result.hasMore());
        verify(manager).expireWaitingNode(candidate, NOW);
    }
}
