package tech.kayys.gamelan.scheduler.redis;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.mutiny.subscription.Cancellable;
import io.vertx.mutiny.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Periodically promotes due durable delayed records into the Redis ready stream.
 *
 * <p>The Redis Lua script is the cross-instance concurrency boundary. This component
 * only prevents overlapping invocations in this process and bounds each promotion
 * batch. It never blocks a worker or scheduler thread waiting for Redis.</p>
 */
@ApplicationScoped
public class RedisDelayedTaskPromoter {

    private static final Logger LOG = LoggerFactory.getLogger(RedisDelayedTaskPromoter.class);
    private static final Duration DEFAULT_INTERVAL = Duration.ofMillis(250);
    private static final int DEFAULT_BATCH_SIZE = 100;

    @Inject
    RedisAPI redisApi;

    @Inject
    RedisDelayedTaskPromotionMetrics metrics;

    @ConfigProperty(name = "gamelan.task-queue.redis.delayed.enabled", defaultValue = "false")
    boolean enabled;

    @ConfigProperty(name = "gamelan.task-queue.redis.delayed.promotion-interval", defaultValue = "250ms")
    Duration promotionInterval;

    @ConfigProperty(name = "gamelan.task-queue.redis.delayed.promotion-batch-size", defaultValue = "100")
    int promotionBatchSize;

    @ConfigProperty(name = "gamelan.task-queue.redis.keyspace.version", defaultValue = "v1")
    String keyspaceVersion;

    @ConfigProperty(name = "gamelan.task-queue.redis.queue-name", defaultValue = "default")
    String queueName;

    @ConfigProperty(name = "gamelan.task-queue.redis.consumer-group")
    Optional<String> consumerGroupOverride;

    private final AtomicBoolean promotionInProgress = new AtomicBoolean();
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final AtomicReference<Cancellable> activePromotion = new AtomicReference<>();
    private volatile ScheduledExecutorService scheduler;
    volatile RedisTaskQueueKeyspace keyspace; // package-private for the promoter tests

    @PostConstruct
    void start() {
        if (!enabled) {
            return;
        }

        keyspace = RedisTaskQueueKeyspace.resolve(
                keyspaceVersion, queueName, consumerGroupOverride.orElse(null));
        if (keyspace.version() != RedisTaskQueueKeyspace.Version.V2) {
            throw new IllegalStateException(
                    "Durable Redis delayed queue requires gamelan.task-queue.redis.keyspace.version=v2");
        }

        Duration interval = promotionInterval != null && !promotionInterval.isZero()
                && !promotionInterval.isNegative() ? promotionInterval : DEFAULT_INTERVAL;
        int batchSize = promotionBatchSize > 0 ? promotionBatchSize : DEFAULT_BATCH_SIZE;
        // Validate bounds before the background task starts.
        RedisTaskQueueScripts.promoteDelayedCommand(keyspace, 0L, batchSize);

        stopping.set(false);
        scheduler = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "gamelan-redis-delayed-promoter");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(
                this::triggerPromotion,
                0L,
                Math.max(1L, interval.toMillis()),
                TimeUnit.MILLISECONDS);
        LOG.info("Redis delayed task promotion enabled: queue={}, interval={}, batchSize={}",
                queueName, interval, batchSize);
    }

    boolean isRunning() {
        return enabled && keyspace != null && scheduler != null && !stopping.get();
    }

    void triggerPromotion() { // package-private for the promoter tests
        if (!enabled || stopping.get() || !promotionInProgress.compareAndSet(false, true)) {
            return;
        }

        long startedAtNanos = System.nanoTime();
        try {
            int batchSize = promotionBatchSize > 0 ? promotionBatchSize : DEFAULT_BATCH_SIZE;
            Cancellable subscription = redisApi.eval(RedisTaskQueueScripts.promoteDelayedCommand(
                            keyspace, System.currentTimeMillis(), batchSize))
                    .subscribe().with(
                            response -> recordPromotion(response, startedAtNanos),
                            error -> recordFailure(error, startedAtNanos));
            activePromotion.set(subscription);
            // A very fast completion can race with publication of the cancellable.
            if (!promotionInProgress.get() || stopping.get()) {
                activePromotion.compareAndSet(subscription, null);
                if (stopping.get()) {
                    subscription.cancel();
                }
            }
        } catch (RuntimeException error) {
            recordFailure(error, startedAtNanos);
        }
    }

    private void recordPromotion(Response response, long startedAtNanos) {
        long elapsedNanos = System.nanoTime() - startedAtNanos;
        try {
            if (response == null || response.size() < 2
                    || response.get(0) == null || response.get(1) == null) {
                throw new IllegalStateException("promotion result must contain promoted and missing-payload counts");
            }
            long promoted = response.get(0).toLong();
            long missingPayloads = response.get(1).toLong();
            if (promoted < 0 || missingPayloads < 0) {
                throw new IllegalStateException("promotion result counts cannot be negative");
            }
            metrics.recordSuccess(promoted, missingPayloads, elapsedNanos);
            if (promoted > 0 || missingPayloads > 0) {
                LOG.info("Redis delayed task promotion completed: queue={}, promoted={}, missingPayloads={}",
                        queueName, promoted, missingPayloads);
            }
        } catch (RuntimeException error) {
            recordFailure(error, startedAtNanos);
        } finally {
            completePromotion();
        }
    }

    private void recordFailure(Throwable error, long startedAtNanos) {
        try {
            metrics.recordFailure(System.nanoTime() - startedAtNanos);
        } catch (RuntimeException metricsError) {
            LOG.warn("Unable to record Redis delayed promotion failure metrics", metricsError);
        } finally {
            LOG.warn("Redis delayed task promotion failed: {}", error.getMessage());
            LOG.debug("Redis delayed task promotion failure", error);
            completePromotion();
        }
    }

    private void completePromotion() {
        promotionInProgress.set(false);
        activePromotion.set(null);
    }

    @PreDestroy
    void stop() {
        stopping.set(true);
        ScheduledExecutorService activeScheduler = scheduler;
        scheduler = null;
        if (activeScheduler != null) {
            activeScheduler.shutdownNow();
            try {
                if (!activeScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    LOG.warn("Redis delayed task promoter did not stop within the shutdown grace period");
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                LOG.warn("Interrupted while stopping Redis delayed task promoter");
            }
        }

        Cancellable active = activePromotion.getAndSet(null);
        if (active != null) {
            active.cancel();
        }
        promotionInProgress.set(false);
    }
}
