package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamPartitionRecoveryCycleTest {

    @Test
    void carriesIndependentCursorsAcrossPartitionRecoveryPages() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 2, 2);
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(planner);

        var first = cycle.recover(2,
                request -> CompletableFuture.completedFuture(
                        new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                                List.of("task-" + request.partition().partition()), "10-0")),
                ignored -> CompletableFuture.completedFuture(true)).toCompletableFuture().join();

        assertEquals(2, first.size());
        assertEquals("10-0", cycle.cursor(0));
        assertEquals("10-0", cycle.cursor(1));
        assertTrue(first.stream().allMatch(batch -> batch.entries().size() == 1));

        var second = cycle.recover(2,
                request -> {
                    assertEquals("10-0", request.cursor());
                    return CompletableFuture.completedFuture(
                            new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                                    List.of(), "0-0"));
                },
                ignored -> CompletableFuture.completedFuture(true)).toCompletableFuture().join();

        assertEquals(2, second.size());
        assertTrue(second.stream().allMatch(batch -> batch.entries().isEmpty()));
        assertEquals("0-0", cycle.cursor(0));
        assertEquals("0-0", cycle.cursor(1));
    }

    @Test
    void validatesOwnershipBeforeReturningAnyRecoveredPage() {
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(
                new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 1, 1));
        AtomicInteger verified = new AtomicInteger();

        var result = cycle.recover(1,
                request -> CompletableFuture.completedFuture(
                        new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                                List.of("valid", "stale"), "20-0")),
                entry -> {
                    verified.incrementAndGet();
                    return CompletableFuture.completedFuture(entry.equals("valid"));
                }).toCompletableFuture();

        assertThrows(CompletionException.class, result::join);
        assertEquals(2, verified.get());
        assertEquals("0-0", cycle.cursor(0));
    }

    @Test
    void doesNotAdvanceAnyPartitionCursorWhenOnePartitionFailsValidation() {
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(
                new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 2, 2));

        var result = cycle.recover(2,
                request -> CompletableFuture.completedFuture(
                        new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                                List.of(request.partition().partition() == 0 ? "ok" : "stale"),
                                "30-0")),
                entry -> CompletableFuture.completedFuture(entry.equals("ok")))
                .toCompletableFuture();

        assertThrows(CompletionException.class, result::join);
        assertEquals("0-0", cycle.cursor(0));
        assertEquals("0-0", cycle.cursor(1));
    }

    @Test
    void rejectsOversizedRecoveryPageWithoutAdvancingCursor() {
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(
                new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 1, 1));

        var result = cycle.recover(1,
                request -> CompletableFuture.completedFuture(
                        new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                                List.of("one", "two"), "40-0")),
                ignored -> CompletableFuture.completedFuture(true)).toCompletableFuture();

        assertThrows(CompletionException.class, result::join);
        assertEquals("0-0", cycle.cursor(0));
    }

    @Test
    void overlappingCyclesCannotOverwriteAnAlreadyAdvancedCursor() {
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(
                new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 1, 1));
        var firstPage = new CompletableFuture<RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<String>>();
        var secondPage = new CompletableFuture<RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<String>>();

        var first = cycle.recover(1, ignored -> firstPage,
                ignored -> CompletableFuture.completedFuture(true)).toCompletableFuture();
        var second = cycle.recover(1, ignored -> secondPage,
                ignored -> CompletableFuture.completedFuture(true)).toCompletableFuture();

        firstPage.complete(new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                List.of("first"), "50-0"));
        assertEquals("50-0", first.join().getFirst().nextCursor());

        secondPage.complete(new RedisGrpcTaskStreamPartitionRecoveryCycle.RecoveryPage<>(
                List.of("second"), "60-0"));
        assertThrows(CompletionException.class, second::join);
        assertEquals("50-0", cycle.cursor(0));
    }

    @Test
    void rejectsInvalidPartitionCursorLookup() {
        var cycle = new RedisGrpcTaskStreamPartitionRecoveryCycle<String>(
                new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 2, 1));

        assertThrows(IllegalArgumentException.class, () -> cycle.cursor(-1));
        assertThrows(IllegalArgumentException.class, () -> cycle.cursor(2));
        assertFalse(cycle.cursor(0).isBlank());
    }
}
