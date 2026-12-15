package tech.kayys.gamelan.dispatcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Executes one bounded poll cycle across the partitions selected by the planner.
 *
 * <p>This class owns only fan-out and result validation. The supplied poller owns
 * Redis group initialization, pending-entry recovery, reads, and transport-specific
 * cancellation. No partition is polled outside the planner's per-cycle bound.</p>
 */
public final class RedisGrpcTaskStreamPartitionPollCycle<T> {

    private final RedisGrpcTaskStreamPartitionCoordinator planner;

    public RedisGrpcTaskStreamPartitionPollCycle(RedisGrpcTaskStreamPartitionCoordinator planner) {
        this.planner = Objects.requireNonNull(planner, "planner cannot be null");
    }

    /**
     * Polls the selected partitions concurrently and returns batches in planner order.
     *
     * <p>The poller must return no more than {@link RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll#capacity()}
     * items for each partition. An over-sized result fails the whole cycle rather than
     * silently dropping work.</p>
     */
    public CompletionStage<List<PartitionBatch<T>>> poll(
            int maxTasks,
            Function<RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll,
                    ? extends CompletionStage<? extends List<T>>> partitionPoller) {
        Objects.requireNonNull(partitionPoller, "partitionPoller cannot be null");

        List<RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll> plan = planner.plan(maxTasks);
        List<CompletableFuture<PartitionBatch<T>>> pending = new ArrayList<>(plan.size());

        for (var partition : plan) {
            CompletionStage<? extends List<T>> stage;
            try {
                stage = Objects.requireNonNull(partitionPoller.apply(partition),
                        "partitionPoller returned null stage");
            } catch (Throwable failure) {
                stage = CompletableFuture.failedFuture(failure);
            }

            pending.add(stage.thenApply(items -> {
                if (items == null) {
                    throw new IllegalStateException(
                            "Partition poll returned null items for partition " + partition.partition());
                }
                if (items.size() > partition.capacity()) {
                    throw new IllegalStateException(
                            "Partition " + partition.partition() + " returned " + items.size()
                                    + " items for capacity " + partition.capacity());
                }
                return new PartitionBatch<>(partition, List.copyOf(items));
            }).toCompletableFuture());
        }

        CompletableFuture<Void> all = CompletableFuture.allOf(
                pending.toArray(CompletableFuture[]::new));
        return all.thenApply(ignored -> pending.stream().map(CompletableFuture::join).toList());
    }

    public record PartitionBatch<T>(
            RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll partition,
            List<T> items) {

        public PartitionBatch {
            Objects.requireNonNull(partition, "partition cannot be null");
            items = List.copyOf(Objects.requireNonNull(items, "items cannot be null"));
            if (items.size() > partition.capacity()) {
                throw new IllegalArgumentException("items exceed partition capacity");
            }
        }
    }
}
