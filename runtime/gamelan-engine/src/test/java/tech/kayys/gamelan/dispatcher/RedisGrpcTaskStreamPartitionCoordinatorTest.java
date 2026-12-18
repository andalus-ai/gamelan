package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamPartitionCoordinatorTest {

    @Test
    void planCoversEveryPartitionInRotatingBoundedBatches() {
        var coordinator = new RedisGrpcTaskStreamPartitionCoordinator("executor/a", 8, 3);

        Set<Integer> visited = new HashSet<>();
        for (int cycle = 0; cycle < 3; cycle++) {
            List<RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll> plan = coordinator.plan(3);
            assertEquals(3, plan.size());
            plan.forEach(poll -> visited.add(poll.partition()));
        }

        assertEquals(Set.of(0, 1, 2, 3, 4, 5, 6, 7), visited);
    }

    @Test
    void planDistributesCapacityWithoutExceedingTheRequestedBudget() {
        var coordinator = new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 64, 4);

        var plan = coordinator.plan(10);

        assertEquals(4, plan.size());
        assertEquals(10, plan.stream().mapToInt(
                RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll::capacity).sum());
        assertEquals(List.of(3, 3, 2, 2),
                plan.stream().map(RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll::capacity).toList());
        assertTrue(plan.stream().allMatch(poll -> poll.capacity() > 0));
    }

    @Test
    void eachPollUsesTheExecutorAndPartitionSpecificInboxAndInFlightKeys() {
        String executor = "executor-{west}";
        var coordinator = new RedisGrpcTaskStreamPartitionCoordinator(executor, 4, 4);

        for (var poll : coordinator.plan(4)) {
            String tag = "{p" + poll.partition() + "}";
            assertEquals(RedisGrpcTaskStreamKeyspace.executorStreamKey(executor, poll.partition()),
                    poll.streamKey());
            assertEquals(RedisGrpcTaskStreamKeyspace.executorInFlightKey(executor, poll.partition()),
                    poll.inFlightKey());
            assertTrue(poll.streamKey().contains(tag));
            assertTrue(poll.inFlightKey().contains(tag));
        }
    }

    @Test
    void planRotatesAcrossCyclesEvenWhenOnlyOnePartitionCanBePolled() {
        var coordinator = new RedisGrpcTaskStreamPartitionCoordinator("executor-a", 5, 1);

        List<Integer> partitions = List.of(
                coordinator.plan(1).getFirst().partition(),
                coordinator.plan(1).getFirst().partition(),
                coordinator.plan(1).getFirst().partition(),
                coordinator.plan(1).getFirst().partition(),
                coordinator.plan(1).getFirst().partition());

        assertEquals(List.of(0, 1, 2, 3, 4), partitions);
    }

    @Test
    void rejectsInvalidConfigurationAndCapacity() {
        assertThrows(IllegalArgumentException.class,
                () -> new RedisGrpcTaskStreamPartitionCoordinator("executor", 0, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisGrpcTaskStreamPartitionCoordinator("executor", 8, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisGrpcTaskStreamPartitionCoordinator(" ", 8, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new RedisGrpcTaskStreamPartitionCoordinator("executor", 8, 1).plan(0));
    }
}
