package tech.kayys.gamelan.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.SystemClock;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;

class NodeWaitDeadlineSchedulerTest {

    @Test
    void scheduledSweepIsDisabledByDefault() {
        NodeWaitDeadlineRecoveryService recovery = mock(NodeWaitDeadlineRecoveryService.class);
        NodeWaitDeadlineScheduler scheduler = new NodeWaitDeadlineScheduler();
        scheduler.recoveryService = recovery;
        scheduler.clock = mock(SystemClock.class);
        scheduler.enabled = false;

        scheduler.runScheduledSweep();

        verify(recovery, never()).runBatch(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyInt(),
                org.mockito.ArgumentMatchers.anyInt());
        assertFalse(scheduler.status().running());
    }

    @Test
    void overlappingTicksAreCoalescedAndShutdownCancelsTheActiveSweep() {
        NodeWaitDeadlineRecoveryService recovery = mock(NodeWaitDeadlineRecoveryService.class);
        NodeWaitDeadlineScheduler scheduler = new NodeWaitDeadlineScheduler();
        scheduler.recoveryService = recovery;
        scheduler.clock = mock(SystemClock.class);
        scheduler.enabled = true;
        scheduler.pageSize = 25;
        scheduler.maxPagesPerTick = 2;
        AtomicBoolean terminated = new AtomicBoolean();

        when(recovery.runBatch(GlobalDueNodeWaitCursor.start(), 25, 2))
                .thenReturn(Uni.createFrom().emitter(emitter ->
                        emitter.onTermination(() -> terminated.set(true))));

        scheduler.runScheduledSweep();
        scheduler.runScheduledSweep();

        assertTrue(scheduler.status().running());
        verify(recovery, org.mockito.Mockito.times(1))
                .runBatch(GlobalDueNodeWaitCursor.start(), 25, 2);

        scheduler.stop();

        assertTrue(terminated.get(), "shutdown must cancel the active recovery subscription");
        assertFalse(scheduler.status().running());
    }

    @Test
    void synchronousSweepFailureReleasesTheSingleFlightGate() {
        NodeWaitDeadlineRecoveryService recovery = mock(NodeWaitDeadlineRecoveryService.class);
        NodeWaitDeadlineScheduler scheduler = new NodeWaitDeadlineScheduler();
        scheduler.recoveryService = recovery;
        scheduler.clock = mock(SystemClock.class);
        scheduler.enabled = true;
        scheduler.pageSize = 25;
        scheduler.maxPagesPerTick = 2;
        when(recovery.runBatch(GlobalDueNodeWaitCursor.start(), 25, 2))
                .thenReturn(Uni.createFrom().failure(new IllegalStateException("recovery unavailable")));

        scheduler.runScheduledSweep();

        assertFalse(scheduler.status().running());
        assertEquals("recovery unavailable", scheduler.status().lastError());

        scheduler.runScheduledSweep();

        verify(recovery, org.mockito.Mockito.times(2))
                .runBatch(GlobalDueNodeWaitCursor.start(), 25, 2);
    }

    @Test
    void scheduledSweepAdvancesCursorAfterBoundedBatch() {
        NodeWaitDeadlineRecoveryService recovery = mock(NodeWaitDeadlineRecoveryService.class);
        SystemClock clock = mock(SystemClock.class);
        NodeWaitDeadlineScheduler scheduler = new NodeWaitDeadlineScheduler();
        scheduler.recoveryService = recovery;
        scheduler.clock = clock;
        scheduler.enabled = true;
        scheduler.pageSize = 25;
        scheduler.maxPagesPerTick = 2;

        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        GlobalDueNodeWaitCursor nextCursor = new GlobalDueNodeWaitCursor("tenant-a", "run-42");
        when(clock.now()).thenReturn(now);
        when(recovery.runBatch(GlobalDueNodeWaitCursor.start(), 25, 2))
                .thenReturn(Uni.createFrom().item(
                        new NodeWaitDeadlineRecoveryService.SweepResult(3, 2, nextCursor, true)));

        scheduler.runScheduledSweep();

        assertEquals(nextCursor, scheduler.status().cursor());
        assertEquals(3, scheduler.status().lastExpiredCount());
        assertEquals(now, scheduler.status().lastCompletedAt());
        assertFalse(scheduler.status().running());
        assertTrue(scheduler.status().enabled());
        verify(recovery).runBatch(GlobalDueNodeWaitCursor.start(), 25, 2);
        scheduler.stop();
    }
}
