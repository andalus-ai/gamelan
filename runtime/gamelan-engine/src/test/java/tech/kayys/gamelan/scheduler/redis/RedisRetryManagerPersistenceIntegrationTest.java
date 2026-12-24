package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.reset;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.redis.datasource.ReactiveRedisDataSource;
import io.quarkus.test.InjectMock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.redis.client.Response;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.scheduler.RetryEntries;

/**
 * Verifies retry and processing sorted-set state survives a Redis server-process
 * restart with AOF enabled. It then verifies a fresh manager recovers the
 * persisted processing claim without disturbing a separately scheduled retry.
 */
@QuarkusTest
@TestProfile(RedisTaskQueueTestProfile.class)
@QuarkusTestResource(value = RedisTaskQueueTestResource.class, restrictToAnnotatedClass = true)
@Execution(ExecutionMode.SAME_THREAD)
class RedisRetryManagerPersistenceIntegrationTest {

    private static final String RETRY_ZSET = "workflow:tasks:retry:zset";
    private static final String PROCESSING_ZSET = "workflow:tasks:retry:processing:zset";
    private static final Duration CLAIM_TTL = Duration.ofMillis(200);

    @Inject
    ReactiveRedisDataSource redis;

    @InjectMock
    EventPublisher eventPublisher;

    @BeforeEach
    void resetRedisAndPublisher() {
        redis.execute("FLUSHDB").await().atMost(Duration.ofSeconds(5));
        reset(eventPublisher);
    }

    @Test
    void aofRestoresRetryAndProcessingQueuesAfterRedisServerProcessRestart() throws Exception {
        TenantId tenantId = TenantId.of("redis-persistence-tenant");
        NodeId nodeId = NodeId.of("redis-persistence-node");
        WorkflowRunId claimedRun = WorkflowRunId.of("redis-persistence-claimed-run");
        WorkflowRunId delayedRun = WorkflowRunId.of("redis-persistence-delayed-run");
        int claimedAttempt = 5;
        int delayedAttempt = 8;

        String claimedEntry = RetryEntries.encode(claimedRun, tenantId, nodeId, claimedAttempt);
        String delayedEntry = RetryEntries.encode(delayedRun, tenantId, nodeId, delayedAttempt);
        CompletableFuture<Void> abandonedPublish = new CompletableFuture<>();
        CountDownLatch firstPublishStarted = new CountDownLatch(1);
        CountDownLatch recoveredPublishStarted = new CountDownLatch(1);
        AtomicInteger publishCount = new AtomicInteger();

        doAnswer(invocation -> {
            if (publishCount.incrementAndGet() == 1) {
                firstPublishStarted.countDown();
                return Uni.createFrom().completionStage(abandonedPublish);
            }
            recoveredPublishStarted.countDown();
            return Uni.createFrom().voidItem();
        }).when(eventPublisher).publishRetry(
                eq(claimedRun), eq(tenantId), eq(nodeId), eq(claimedAttempt));

        RedisRetryManager firstManager = newManager();
        firstManager.scheduleRetry(claimedRun, tenantId, nodeId, claimedAttempt, Duration.ZERO)
                .await().atMost(Duration.ofSeconds(5));
        firstManager.scheduleRetry(delayedRun, tenantId, nodeId, delayedAttempt, Duration.ofMinutes(10))
                .await().atMost(Duration.ofSeconds(5));

        firstManager.processRetryQueue();
        assertTrue(firstPublishStarted.await(5, TimeUnit.SECONDS),
                "the first manager should claim and begin publishing the due retry");

        assertEquals(1L, sortedSetCardinality(RETRY_ZSET));
        assertEquals(1L, sortedSetCardinality(PROCESSING_ZSET));
        String delayedScoreBeforeRestart = sortedSetScore(RETRY_ZSET, delayedEntry);
        String claimedScoreBeforeRestart = sortedSetScore(PROCESSING_ZSET, claimedEntry);
        assertNotNull(delayedScoreBeforeRestart);
        assertNotNull(claimedScoreBeforeRestart);

        // Restart only the Redis server process. The container and /data directory
        // remain intact, so Redis must reconstruct both sorted sets from its AOF.
        RedisTaskQueueTestResource.restartRedisProcess();

        assertEquals(1L, sortedSetCardinality(RETRY_ZSET));
        assertEquals(1L, sortedSetCardinality(PROCESSING_ZSET));
        assertEquals(delayedScoreBeforeRestart, sortedSetScore(RETRY_ZSET, delayedEntry));
        assertEquals(claimedScoreBeforeRestart, sortedSetScore(PROCESSING_ZSET, claimedEntry));

        // Let the persisted processing lease expire, then recover it using a manager
        // instance with no shared in-memory inFlight state.
        Thread.sleep(CLAIM_TTL.toMillis() + 100);
        RedisRetryManager recoveredManager = newManager();
        recoveredManager.processRetryQueue();

        assertTrue(recoveredPublishStarted.await(5, TimeUnit.SECONDS),
                "a fresh manager should reclaim the persisted processing entry");
        awaitProcessingQueueDrained();

        assertEquals(2, publishCount.get(),
                "recovery after publish-before-ack failure is at-least-once");
        assertEquals(1L, sortedSetCardinality(RETRY_ZSET),
                "the independent future retry must remain scheduled");
        assertEquals(delayedScoreBeforeRestart, sortedSetScore(RETRY_ZSET, delayedEntry));
        assertEquals(0L, sortedSetCardinality(PROCESSING_ZSET));

        abandonedPublish.complete(null);
    }

    private RedisRetryManager newManager() {
        RedisRetryManager manager = new RedisRetryManager();
        manager.redis = redis;
        manager.eventPublisher = eventPublisher;
        manager.claimTtl = CLAIM_TTL;
        manager.batchSize = 10;
        return manager;
    }

    private long sortedSetCardinality(String key) {
        Response response = redis.execute("ZCARD", key).await().atMost(Duration.ofSeconds(5));
        return response.toLong();
    }

    private String sortedSetScore(String key, String member) {
        Response response = redis.execute("ZSCORE", key, member).await().atMost(Duration.ofSeconds(5));
        return response != null ? response.toString() : null;
    }

    private void awaitProcessingQueueDrained() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (sortedSetCardinality(PROCESSING_ZSET) == 0L) {
                return;
            }
            Thread.sleep(25);
        }
        assertEquals(0L, sortedSetCardinality(PROCESSING_ZSET),
                "successful recovery should acknowledge the processing claim");
    }
}
