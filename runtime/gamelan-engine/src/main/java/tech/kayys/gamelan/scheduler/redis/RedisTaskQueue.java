package tech.kayys.gamelan.scheduler.redis;

import java.time.Duration;
import java.time.Instant;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import io.quarkus.redis.datasource.codecs.Codec;
import io.quarkus.redis.datasource.codecs.Codecs;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.quarkus.redis.datasource.ReactiveRedisDataSource;
import io.quarkus.redis.datasource.stream.ClaimedMessages;
import io.quarkus.redis.datasource.stream.XGroupCreateArgs;
import io.quarkus.redis.datasource.stream.XReadGroupArgs;
import io.quarkus.redis.datasource.stream.StreamMessage;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.redis.client.RedisAPI;
import io.vertx.redis.client.Response;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.scheduler.TaskQueue;
import tech.kayys.gamelan.engine.queue.TaskQueueMetadata;

/**
 * High-performance Task Queue using Redis Streams
 */
@ApplicationScoped
@jakarta.enterprise.inject.Alternative
@jakarta.annotation.Priority(1)
// An enabled alternative beats every other TaskQueue, so without this guard a standalone runtime (scheduler mode "local", file or in-memory
// queue) still wired Redis and tried to reach it at startup. The mode is a build-time property: the distributed runtime sets it to "redis".
@io.quarkus.arc.properties.IfBuildProperty(name = "gamelan.scheduler.mode", stringValue = "redis")
public class RedisTaskQueue implements TaskQueue {

    private static final Logger LOG = LoggerFactory.getLogger(RedisTaskQueue.class);
    private static final String PAYLOAD_FIELD = "payload";
    private static final Duration DEFAULT_BLOCK_TIMEOUT = Duration.ofSeconds(1);
    private static final Duration DEFAULT_RECLAIM_IDLE_TIMEOUT = Duration.ofMinutes(5);
    private static final int DEFAULT_READ_BATCH_SIZE = 10;
    private static final int DEFAULT_RECLAIM_BATCH_SIZE = 100;

    public static final String STREAM_KEY = "workflow:tasks:stream";
    public static final String FENCING_KEY = "workflow:tasks:fencing";
    public static final String GROUP_NAME = "gamelan-engine-group";
    private static final String CONSUMER_NAME = "engine-" + java.util.UUID.randomUUID().toString().substring(0, 8);

    private RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.legacy();

    @Inject
    ReactiveRedisDataSource redis;

    @Inject
    RedisAPI redisApi;


    @ConfigProperty(name = "gamelan.task-queue.redis.keyspace.version", defaultValue = "v1")
    String keyspaceVersion;

    @ConfigProperty(name = "gamelan.task-queue.redis.queue-name", defaultValue = "default")
    String queueName;

    @ConfigProperty(name = "gamelan.task-queue.redis.consumer-group")
    Optional<String> consumerGroupOverride;

    @ConfigProperty(name = "gamelan.task-queue.redis.block-timeout", defaultValue = "1s")
    Duration blockTimeout;

    @ConfigProperty(name = "gamelan.task-queue.redis.read-batch-size", defaultValue = "10")
    int readBatchSize;

    @ConfigProperty(name = "gamelan.task-queue.redis.reclaim-idle-timeout", defaultValue = "5m")
    Duration reclaimIdleTimeout;

    @ConfigProperty(name = "gamelan.task-queue.redis.reclaim-batch-size", defaultValue = "100")
    int reclaimBatchSize;

    @ConfigProperty(name = "gamelan.task-queue.redis.delayed.enabled", defaultValue = "false")
    boolean delayedQueueEnabled;

    @PostConstruct
    void init() {
        keyspace = RedisTaskQueueKeyspace.resolve(keyspaceVersion, queueName, consumerGroupOverride.orElse(null));
        redis.stream(String.class, String.class, NodeExecutionTask.class)
            .xgroupCreate(keyspace.streamKey(), keyspace.consumerGroup(), "0", new XGroupCreateArgs().mkstream())
            .onFailure().recoverWithUni(err -> {
                if (err.getMessage().contains("BUSYGROUP")) {
                    return Uni.createFrom().voidItem();
                }
                LOG.error("Failed to create Redis Stream consumer group", err);
                return Uni.createFrom().failure(err);
            })
            .subscribe().with(v -> LOG.info("Redis Task Queue initialized: Keyspace={}, Group={}, Consumer={}", keyspace.version(), keyspace.consumerGroup(), CONSUMER_NAME));
    }

    @Override
    public Uni<Void> enqueue(NodeExecutionTask task) {
        NodeExecutionTask deliveryTask = deliveryPayload(task, Instant.now());
        return redis.stream(String.class, String.class, NodeExecutionTask.class)
            .xadd(keyspace.streamKey(), Map.of(PAYLOAD_FIELD, deliveryTask))
            .invoke(id -> LOG.debug("Task enqueued to Redis Stream: {} (ID: {})", deliveryTask.nodeId().value(), id))
            .replaceWithVoid();
    }

    @Override
    public Multi<QueuedTask> consume() {
        return Multi.createBy().repeating()
            .uni(this::poll)
            .whilst(tasks -> true)
            .onItem().disjoint();
    }

    @Override
    public Uni<Void> acknowledge(String messageId) {
        return redisApi.eval(RedisTaskQueueScripts.acknowledgeUnfencedCommand(keyspace, messageId))
                .flatMap(response -> {
                    if (scriptSucceeded(response)) {
                        return Uni.createFrom().voidItem();
                    }
                    return Uni.createFrom().failure(new IllegalStateException(
                            "Redis task acknowledgement rejected: entry is not pending or has a fencing token"));
                });
    }

    @Override
    public Uni<Void> acknowledge(QueuedTask queuedTask) {
        Objects.requireNonNull(queuedTask, "queuedTask cannot be null");
        if (!queuedTask.hasFencingToken()) {
            return acknowledge(queuedTask.messageId());
        }
        return redisApi.eval(RedisTaskQueueScripts.acknowledgeFencedCommand(
                        keyspace,
                        queuedTask.messageId(),
                        CONSUMER_NAME,
                        queuedTask.fencingToken()))
                .flatMap(response -> {
                    if (scriptSucceeded(response)) {
                        return Uni.createFrom().voidItem();
                    }
                    return Uni.createFrom().failure(new IllegalStateException(
                            "Redis task acknowledgement rejected: delivery ownership or fencing token is stale"));
                });
    }

    @Override
    public Uni<Boolean> renewLease(QueuedTask queuedTask, Duration leaseDuration) {
        Objects.requireNonNull(queuedTask, "queuedTask cannot be null");
        if (!queuedTask.hasFencingToken()) {
            return Uni.createFrom().item(false);
        }
        return redisApi.eval(RedisTaskQueueScripts.renewFencedCommand(
                        keyspace,
                        queuedTask.messageId(),
                        CONSUMER_NAME,
                        queuedTask.fencingToken(),
                        safeDuration(reclaimIdleTimeout, DEFAULT_RECLAIM_IDLE_TIMEOUT)))
                .map(RedisTaskQueue::scriptSucceeded)
                .onFailure().recoverWithItem(error -> {
                    LOG.warn("Redis task queue lease renewal failed for message {}: {}",
                            queuedTask.messageId(),
                            errorSummary(error));
                    LOG.debug("Redis task queue lease renewal failed", error);
                    return false;
                });
    }

    @Override
    public Uni<Void> defer(QueuedTask queuedTask, Duration delay, String reason) {
        Objects.requireNonNull(queuedTask, "queuedTask cannot be null");
        if (!queuedTask.hasFencingToken()) {
            return Uni.createFrom().failure(new UnsupportedOperationException(
                    "Redis fenced defer requires a delivery carrying its fencing token"));
        }

        NodeExecutionTask deferredTask = TaskQueueMetadata.deferredTask(queuedTask, reason);
        final String serializedPayload;
        try {
            serializedPayload = serializePayload(deferredTask);
        } catch (RuntimeException error) {
            return Uni.createFrom().failure(error);
        }

        Duration effectiveDelay = delay != null && !delay.isNegative()
                ? delay
                : Duration.ZERO;
        if (delayedQueueEnabled) {
            final long dueAtEpochMillis;
            try {
                dueAtEpochMillis = Math.addExact(System.currentTimeMillis(), effectiveDelay.toMillis());
            } catch (ArithmeticException error) {
                return Uni.createFrom().failure(new IllegalArgumentException(
                        "Redis delayed task due time exceeds the supported epoch-millisecond range", error));
            }
            return redisApi.eval(RedisTaskQueueScripts.deferDelayedFencedCommand(
                            keyspace,
                            queuedTask.messageId(),
                            CONSUMER_NAME,
                            queuedTask.fencingToken(),
                            safeDuration(reclaimIdleTimeout, DEFAULT_RECLAIM_IDLE_TIMEOUT),
                            dueAtEpochMillis,
                            java.util.UUID.randomUUID().toString(),
                            serializedPayload))
                    .flatMap(response -> {
                        if (scriptSucceeded(response)) {
                            return Uni.createFrom().voidItem();
                        }
                        return Uni.createFrom().failure(new IllegalStateException(
                                "Redis delayed defer rejected: delivery ownership or fencing token is stale"));
                    });
        }

        Uni<Void> wait = Uni.createFrom().voidItem();
        if (!effectiveDelay.isZero()) {
            wait = wait.onItem().delayIt().by(effectiveDelay);
        }

        return wait.flatMap(ignored -> redisApi.eval(RedisTaskQueueScripts.deferFencedCommand(
                        keyspace,
                        queuedTask.messageId(),
                        CONSUMER_NAME,
                        queuedTask.fencingToken(),
                        safeDuration(reclaimIdleTimeout, DEFAULT_RECLAIM_IDLE_TIMEOUT),
                        serializedPayload)))
                .flatMap(response -> {
                    if (scriptSucceeded(response)) {
                        return Uni.createFrom().voidItem();
                    }
                    return Uni.createFrom().failure(new IllegalStateException(
                            "Redis task defer rejected: delivery ownership or fencing token is stale"));
                });
    }

    @Override
    public boolean supportsFencingTokens() {
        return true;
    }

    @Override
    public Uni<TaskQueue.QueueStats> stats() {
        Instant observedAt = Instant.now();
        return redisApi.xinfo(List.of("GROUPS", keyspace.streamKey()))
                .map(groups -> statsFromGroups(groups, observedAt))
                .onFailure().recoverWithItem(error -> {
                    LOG.warn("Redis task queue stats unavailable: {}", errorSummary(error));
                    LOG.debug("Redis task queue stats unavailable", error);
                    return TaskQueue.QueueStats.unknownAt(observedAt);
                });
    }

    static TaskQueue.QueueStats statsFromGroupValues(
            String groupName,
            Long pending,
            Long lag,
            Instant observedAt) {
        return statsFromGroupValues(GROUP_NAME, groupName, pending, lag, observedAt);
    }

    static TaskQueue.QueueStats statsFromGroupValues(
            String expectedGroupName,
            String groupName,
            Long pending,
            Long lag,
            Instant observedAt) {
        if (!expectedGroupName.equals(groupName) || pending == null || lag == null) {
            return TaskQueue.QueueStats.unknownAt(observedAt);
        }
        long leased = Math.max(0, pending);
        long available = Math.max(0, lag);
        return TaskQueue.QueueStats.knownAt(
                observedAt,
                available + leased,
                available,
                leased,
                0,
                0);
    }

    /**
     * Serialize through the same codec registry used by ReactiveRedisDataSource.
     * Lua receives a string argument, so reject codecs whose output is not losslessly
     * representable as UTF-8 rather than silently corrupting a binary payload.
     */
    static String serializePayload(NodeExecutionTask task) {
        Objects.requireNonNull(task, "task cannot be null");
        Codec codec = Codecs.getDefaultCodecFor(NodeExecutionTask.class);
        byte[] encoded = codec.encode(task);
        if (encoded == null) {
            throw new IllegalStateException("Redis task codec returned a null payload");
        }
        String payload = new String(encoded, StandardCharsets.UTF_8);
        if (!Arrays.equals(encoded, payload.getBytes(StandardCharsets.UTF_8))) {
            throw new IllegalStateException(
                    "Redis task codec produced non-UTF-8 payload; fenced defer cannot safely pass it through Lua");
        }
        return payload;
    }

    static NodeExecutionTask deliveryPayload(NodeExecutionTask task, Instant now) {
        Objects.requireNonNull(task, "task cannot be null");
        return TaskQueueMetadata.deliveryTask(task, now);
    }

    static TaskQueue.QueuedTask queuedTask(String messageId, NodeExecutionTask task, Instant now) {
        return queuedTask(messageId, task, now, false);
    }

    static TaskQueue.QueuedTask queuedTask(String messageId, NodeExecutionTask task, Instant now, boolean reclaimed) {
        return queuedTask(messageId, task, now, reclaimed, DEFAULT_RECLAIM_IDLE_TIMEOUT);
    }

    static TaskQueue.QueuedTask queuedTask(
            String messageId,
            NodeExecutionTask task,
            Instant now,
            boolean reclaimed,
            Duration leaseDuration) {
        return queuedTask(messageId, task, now, reclaimed, leaseDuration, QueuedTask.UNFENCED);
    }

    static TaskQueue.QueuedTask queuedTask(
            String messageId,
            NodeExecutionTask task,
            Instant now,
            boolean reclaimed,
            Duration leaseDuration,
            long fencingToken) {
        Instant reference = now != null ? now : Instant.now();
        Duration effectiveLeaseDuration = safeDuration(leaseDuration, DEFAULT_RECLAIM_IDLE_TIMEOUT);
        TaskQueue.QueuedTask queuedTask = new QueuedTask(
                messageId,
                deliveryPayload(task, reference),
                messageId,
                reference.plus(effectiveLeaseDuration),
                fencingToken);
        if (!reclaimed) {
            return queuedTask;
        }
        return new QueuedTask(
                queuedTask.messageId(),
                TaskQueueMetadata.redeliveredTask(queuedTask),
                queuedTask.leaseId(),
                queuedTask.leaseExpiresAt(),
                fencingToken);
    }

    private Uni<List<QueuedTask>> poll() {
        return reclaimStalePending()
                .flatMap(reclaimed -> {
                    if (reclaimed != null && !reclaimed.isEmpty()) {
                        return allocateFencingTokens(reclaimed);
                    }
                    return readNew().flatMap(this::allocateFencingTokens);
                });
    }

    private Uni<List<QueuedTask>> allocateFencingTokens(List<RedisDelivery> deliveries) {
        if (deliveries == null || deliveries.isEmpty()) {
            return Uni.createFrom().item(List.of());
        }
        return Multi.createFrom().iterable(deliveries)
                .onItem().transformToUniAndConcatenate(delivery ->
                        redisApi.eval(RedisTaskQueueScripts.allocateFencingTokenCommand(
                                        keyspace,
                                        delivery.message().id(),
                                        CONSUMER_NAME))
                                .map(response -> {
                                    long token = response == null ? 0L : response.toLong();
                                    if (token <= 0L) {
                                        // Ownership changed after read/claim. Never emit a tokenless delivery.
                                        return Optional.<QueuedTask>empty();
                                    }
                                    return Optional.of(queuedTask(
                                            delivery.message().id(),
                                            delivery.message().payload().get(PAYLOAD_FIELD),
                                            Instant.now(),
                                            delivery.reclaimed(),
                                            safeDuration(reclaimIdleTimeout, DEFAULT_RECLAIM_IDLE_TIMEOUT),
                                            token));
                                }))
                .select().where(Optional::isPresent)
                .onItem().transform(Optional::get)
                .collect().asList();
    }

    private Uni<List<RedisDelivery>> reclaimStalePending() {
        int batchSize = effectiveReclaimBatchSize(readBatchSize, reclaimBatchSize);
        return redis.stream(String.class, String.class, NodeExecutionTask.class)
                .xautoclaim(
                        keyspace.streamKey(),
                        keyspace.consumerGroup(),
                        CONSUMER_NAME,
                        safeDuration(reclaimIdleTimeout, DEFAULT_RECLAIM_IDLE_TIMEOUT),
                        "0-0",
                        batchSize)
                .map(ClaimedMessages::getMessages)
                .onItem().ifNull()
                .continueWith(List.<StreamMessage<String, String, NodeExecutionTask>>of())
                .map(messages -> deliveries(messages, true))
                .onFailure().recoverWithItem(error -> {
                    LOG.warn("Redis task queue stale pending reclaim failed; reading new work only: {}",
                            errorSummary(error));
                    LOG.debug("Redis task queue stale pending reclaim failed", error);
                    return List.of();
                });
    }

    private Uni<List<RedisDelivery>> readNew() {
        return redis.stream(String.class, String.class, NodeExecutionTask.class)
                .xreadgroup(
                        keyspace.consumerGroup(),
                        CONSUMER_NAME,
                        Map.of(keyspace.streamKey(), ">"),
                        new XReadGroupArgs()
                                .count(effectiveReadBatchSize(readBatchSize))
                                .block(safeDuration(blockTimeout, DEFAULT_BLOCK_TIMEOUT)))
                .onItem().ifNull()
                .continueWith(List.<StreamMessage<String, String, NodeExecutionTask>>of())
                .map(messages -> deliveries(messages, false));
    }

    static int effectiveReadBatchSize(int readBatchSize) {
        return positiveInt(readBatchSize, DEFAULT_READ_BATCH_SIZE);
    }

    static int effectiveReclaimBatchSize(int readBatchSize, int reclaimBatchSize) {
        return Math.min(effectiveReadBatchSize(readBatchSize), positiveInt(reclaimBatchSize, DEFAULT_RECLAIM_BATCH_SIZE));
    }

    static Duration safeDuration(Duration value, Duration fallback) {
        return value != null && !value.isZero() && !value.isNegative()
                ? value
                : fallback;
    }

    static boolean scriptSucceeded(Object response) {
        return response instanceof Response redisResponse && redisResponse.toLong() == 1L;
    }

    private static int positiveInt(int value, int fallback) {
        return value > 0 ? value : fallback;
    }

    private static List<RedisDelivery> deliveries(
            List<StreamMessage<String, String, NodeExecutionTask>> messages,
            boolean reclaimed) {
        if (messages == null || messages.isEmpty()) {
            return List.of();
        }
        return messages.stream()
                .map(message -> new RedisDelivery(message, reclaimed))
                .toList();
    }

    private TaskQueue.QueueStats statsFromGroups(Response groups, Instant observedAt) {
        if (groups == null) {
            return TaskQueue.QueueStats.unknownAt(observedAt);
        }
        for (Response group : groups) {
            Optional<String> name = stringValue(group, "name");
            if (name.isPresent() && keyspace.consumerGroup().equals(name.get())) {
                return statsFromGroupValues(
                        keyspace.consumerGroup(),
                        name.get(),
                        longValue(group, "pending").orElse(null),
                        longValue(group, "lag").orElse(null),
                        observedAt);
            }
        }
        return TaskQueue.QueueStats.unknownAt(observedAt);
    }

    private static Optional<String> stringValue(Response keyValuePairs, String key) {
        return value(keyValuePairs, key).map(Response::toString);
    }

    private static Optional<Long> longValue(Response keyValuePairs, String key) {
        return value(keyValuePairs, key).map(Response::toLong);
    }

    private static Optional<Response> value(Response keyValuePairs, String key) {
        if (keyValuePairs == null) {
            return Optional.empty();
        }
        for (int index = 0; index + 1 < keyValuePairs.size(); index += 2) {
            Response candidateKey = keyValuePairs.get(index);
            if (candidateKey != null && key.equals(candidateKey.toString())) {
                return Optional.ofNullable(keyValuePairs.get(index + 1));
            }
        }
        return Optional.empty();
    }

    private static String errorSummary(Throwable error) {
        String message = error.getMessage();
        return message == null || message.isBlank()
                ? error.getClass().getSimpleName()
                : error.getClass().getSimpleName() + ": " + message.replaceAll("\\s+", " ").trim();
    }

    private record RedisDelivery(StreamMessage<String, String, NodeExecutionTask> message, boolean reclaimed) {
    }
}
