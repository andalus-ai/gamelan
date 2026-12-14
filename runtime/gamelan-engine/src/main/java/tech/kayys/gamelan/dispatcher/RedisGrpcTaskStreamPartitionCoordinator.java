package tech.kayys.gamelan.dispatcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Plans bounded, fair polling cycles over the partitioned Redis task inboxes.
 *
 * <p>Task placement is hash-based, so a consumer must not assume that an
 * executor's work is present in a single stream. This coordinator rotates the
 * first partition on every cycle and distributes the requested read capacity
 * across a bounded subset of partitions. It performs no Redis I/O and owns no
 * lifecycle state; the broker remains responsible for backpressure and
 * cancellation.</p>
 */
public final class RedisGrpcTaskStreamPartitionCoordinator {

    private final String executorId;
    private final int partitionCount;
    private final int maxPartitionsPerPoll;
    private final AtomicInteger nextPartition = new AtomicInteger();

    public RedisGrpcTaskStreamPartitionCoordinator(
            String executorId,
            int partitionCount,
            int maxPartitionsPerPoll) {
        this.executorId = requireText(executorId, "executorId");
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be positive");
        }
        if (maxPartitionsPerPoll <= 0) {
            throw new IllegalArgumentException("maxPartitionsPerPoll must be positive");
        }
        this.partitionCount = partitionCount;
        this.maxPartitionsPerPoll = Math.min(partitionCount, maxPartitionsPerPoll);
    }

    /**
     * Returns one bounded polling plan. Capacity is always positive and the
     * sum of per-partition capacities is exactly {@code maxTasks}.
     */
    public List<PartitionPoll> plan(int maxTasks) {
        if (maxTasks <= 0) {
            throw new IllegalArgumentException("maxTasks must be positive");
        }

        int selectedCount = Math.min(maxTasks, maxPartitionsPerPoll);
        int first = Math.floorMod(nextPartition.getAndAdd(selectedCount), partitionCount);
        int baseCapacity = maxTasks / selectedCount;
        int extraCapacity = maxTasks % selectedCount;

        List<PartitionPoll> polls = new ArrayList<>(selectedCount);
        for (int offset = 0; offset < selectedCount; offset++) {
            int partition = (first + offset) % partitionCount;
            int capacity = baseCapacity + (offset < extraCapacity ? 1 : 0);
            polls.add(new PartitionPoll(
                    partition,
                    RedisGrpcTaskStreamKeyspace.executorStreamKey(executorId, partition),
                    RedisGrpcTaskStreamKeyspace.executorInFlightKey(executorId, partition),
                    capacity));
        }
        return List.copyOf(polls);
    }

    public int partitionCount() {
        return partitionCount;
    }

    public int maxPartitionsPerPoll() {
        return maxPartitionsPerPoll;
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name + " cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value;
    }

    public record PartitionPoll(
            int partition,
            String streamKey,
            String inFlightKey,
            int capacity) {

        public PartitionPoll {
            if (partition < 0) {
                throw new IllegalArgumentException("partition cannot be negative");
            }
            requireText(streamKey, "streamKey");
            requireText(inFlightKey, "inFlightKey");
            if (capacity <= 0) {
                throw new IllegalArgumentException("capacity must be positive");
            }
        }
    }
}
