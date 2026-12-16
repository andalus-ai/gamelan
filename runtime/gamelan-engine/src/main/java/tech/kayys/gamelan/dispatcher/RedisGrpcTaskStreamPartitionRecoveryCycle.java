package tech.kayys.gamelan.dispatcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/**
 * Coordinates bounded pending-entry recovery across the partitions selected by
 * {@link RedisGrpcTaskStreamPartitionCoordinator}.
 *
 * <p>The adapter supplies the Redis XAUTOCLAIM operation and an ownership
 * verifier. A page is made visible only after every entry has passed ownership
 * verification. Its cursor is committed only after that validation succeeds.
 * This class performs no Redis I/O and does not itself establish atomicity
 * between Redis claiming and ownership verification.</p>
 */
public final class RedisGrpcTaskStreamPartitionRecoveryCycle<T> {

    public static final String INITIAL_CURSOR = "0-0";

    private final RedisGrpcTaskStreamPartitionCoordinator planner;
    private final ConcurrentMap<Integer, String> cursors = new ConcurrentHashMap<>();

    public RedisGrpcTaskStreamPartitionRecoveryCycle(
            RedisGrpcTaskStreamPartitionCoordinator planner) {
        this.planner = Objects.requireNonNull(planner, "planner cannot be null");
    }

    /**
     * Recovers one bounded page from each selected partition.
     *
     * <p>Ownership verification is fail-closed: a false result or failed
     * verification fails the cycle and leaves that partition's cursor
     * unchanged. The adapter must use the exact persisted assignment envelope
     * (executor, lease ID and fencing token) when implementing the verifier.</p>
     */
    public CompletionStage<List<PartitionRecoveryBatch<T>>> recover(
            int maxTasks,
            Function<RecoveryRequest, ? extends CompletionStage<RecoveryPage<T>>> pageFetcher,
            Function<T, ? extends CompletionStage<Boolean>> ownershipVerifier) {
        Objects.requireNonNull(pageFetcher, "pageFetcher cannot be null");
        Objects.requireNonNull(ownershipVerifier, "ownershipVerifier cannot be null");

        List<RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll> plan = planner.plan(maxTasks);
        List<CompletableFuture<PartitionRecoveryBatch<T>>> pending = new ArrayList<>(plan.size());

        for (var partition : plan) {
            String cursor = cursors.computeIfAbsent(partition.partition(), ignored -> INITIAL_CURSOR);
            RecoveryRequest request = new RecoveryRequest(partition, cursor, partition.capacity());

            CompletionStage<RecoveryPage<T>> fetched;
            try {
                fetched = Objects.requireNonNull(pageFetcher.apply(request),
                        "pageFetcher returned null stage");
            } catch (Throwable failure) {
                fetched = CompletableFuture.failedFuture(failure);
            }

            pending.add(fetched.thenCompose(page ->
                    verifyPage(partition, cursor, page, ownershipVerifier)).toCompletableFuture());
        }

        return CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> pending.stream().map(CompletableFuture::join).toList());
    }

    /** Returns the next cursor to use for a partition, or the initial cursor. */
    public String cursor(int partition) {
        if (partition < 0 || partition >= planner.partitionCount()) {
            throw new IllegalArgumentException("partition is outside the configured range");
        }
        return cursors.getOrDefault(partition, INITIAL_CURSOR);
    }

    private CompletionStage<PartitionRecoveryBatch<T>> verifyPage(
            RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll partition,
            String expectedCursor,
            RecoveryPage<T> page,
            Function<T, ? extends CompletionStage<Boolean>> ownershipVerifier) {
        if (page == null) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Recovery page is null for partition " + partition.partition()));
        }
        if (page.entries().size() > partition.capacity()) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Partition " + partition.partition() + " returned " + page.entries().size()
                            + " entries for recovery capacity " + partition.capacity()));
        }

        List<CompletableFuture<Boolean>> checks = new ArrayList<>(page.entries().size());
        for (T entry : page.entries()) {
            CompletionStage<Boolean> check;
            try {
                check = Objects.requireNonNull(ownershipVerifier.apply(entry),
                        "ownershipVerifier returned null stage");
            } catch (Throwable failure) {
                check = CompletableFuture.failedFuture(failure);
            }
            checks.add(check.thenApply(valid -> {
                if (!Boolean.TRUE.equals(valid)) {
                    throw new CompletionException(new SecurityException(
                            "Recovered stream entry failed ownership verification"));
                }
                return true;
            }).toCompletableFuture());
        }

        return CompletableFuture.allOf(checks.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    // Compare-and-set prevents overlapping cycles from silently
                    // overwriting a cursor advanced by another cycle.
                    if (!cursors.replace(partition.partition(), expectedCursor, page.nextCursor())) {
                        throw new CompletionException(new IllegalStateException(
                                "Recovery cursor changed concurrently for partition "
                                        + partition.partition()));
                    }
                    return new PartitionRecoveryBatch<>(partition, expectedCursor,
                            page.nextCursor(), page.entries());
                });
    }

    public record RecoveryRequest(
            RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll partition,
            String cursor,
            int capacity) {
        public RecoveryRequest {
            Objects.requireNonNull(partition, "partition cannot be null");
            requireText(cursor, "cursor");
            if (capacity <= 0 || capacity > partition.capacity()) {
                throw new IllegalArgumentException("capacity must be positive and within partition budget");
            }
        }
    }

    public record RecoveryPage<T>(List<T> entries, String nextCursor) {
        public RecoveryPage {
            entries = List.copyOf(Objects.requireNonNull(entries, "entries cannot be null"));
            requireText(nextCursor, "nextCursor");
        }
    }

    public record PartitionRecoveryBatch<T>(
            RedisGrpcTaskStreamPartitionCoordinator.PartitionPoll partition,
            String previousCursor,
            String nextCursor,
            List<T> entries) {
        public PartitionRecoveryBatch {
            Objects.requireNonNull(partition, "partition cannot be null");
            requireText(previousCursor, "previousCursor");
            requireText(nextCursor, "nextCursor");
            entries = List.copyOf(Objects.requireNonNull(entries, "entries cannot be null"));
            if (entries.size() > partition.capacity()) {
                throw new IllegalArgumentException("entries exceed partition recovery capacity");
            }
        }
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name + " cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value;
    }
}
