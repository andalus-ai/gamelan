package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamPartitionPollCycleTest {

    @Test
    void pollsOnlyPlannedPartitionsAndPreservesPlannerOrder() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("worker-a", 8, 3);
        var cycle = new RedisGrpcTaskStreamPartitionPollCycle<String>(planner);
        AtomicInteger calls = new AtomicInteger();

        var batches = cycle.poll(5, partition -> {
            calls.incrementAndGet();
            return CompletableFuture.completedFuture(
                    List.of("p" + partition.partition()));
        }).toCompletableFuture().join();

        assertEquals(3, calls.get());
        assertEquals(3, batches.size());
        assertEquals(List.of(0, 1, 2),
                batches.stream().map(batch -> batch.partition().partition()).toList());
        assertEquals(List.of("p0", "p1", "p2"),
                batches.stream().flatMap(batch -> batch.items().stream()).toList());
    }

    @Test
    void pollerCannotExceedItsAssignedPartitionCapacity() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("worker-a", 4, 2);
        var cycle = new RedisGrpcTaskStreamPartitionPollCycle<String>(planner);

        var failure = assertThrows(CompletionException.class,
                () -> cycle.poll(2, ignored -> CompletableFuture.completedFuture(
                        List.of("one", "two"))).toCompletableFuture().join());

        assertTrue(failure.getCause().getMessage().contains("returned 2 items for capacity 1"));
    }

    @Test
    void synchronousPollerFailureBecomesFailedCycle() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("worker-a", 4, 2);
        var cycle = new RedisGrpcTaskStreamPartitionPollCycle<String>(planner);
        IllegalStateException expected = new IllegalStateException("redis unavailable");

        var failure = assertThrows(CompletionException.class,
                () -> cycle.poll(2, ignored -> {
                    throw expected;
                }).toCompletableFuture().join());

        assertEquals(expected, failure.getCause());
    }

    @Test
    void rejectsNullPollerAndNullPollResult() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("worker-a", 4, 1);
        var cycle = new RedisGrpcTaskStreamPartitionPollCycle<String>(planner);

        assertThrows(NullPointerException.class, () -> cycle.poll(1, null));
        var failure = assertThrows(CompletionException.class,
                () -> cycle.poll(1, ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture().join());
        assertTrue(failure.getCause().getMessage().contains("returned null items"));
    }

    @Test
    void batchesAreImmutable() {
        var planner = new RedisGrpcTaskStreamPartitionCoordinator("worker-a", 1, 1);
        var cycle = new RedisGrpcTaskStreamPartitionPollCycle<String>(planner);

        var batch = cycle.poll(1, ignored -> CompletableFuture.completedFuture(List.of("task")))
                .toCompletableFuture().join().getFirst();

        assertThrows(UnsupportedOperationException.class, () -> batch.items().add("other"));
    }
}
