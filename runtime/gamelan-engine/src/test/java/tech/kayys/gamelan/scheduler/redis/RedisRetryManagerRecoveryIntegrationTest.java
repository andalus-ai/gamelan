package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

import io.quarkus.redis.datasource.ReactiveRedisDataSource;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.test.junit.mockito.InjectMock;
import io.smallrye.mutiny.Uni;
import io.vertx.redis.client.Response;
import tech.kayys.gamelan.engine.event.EventPublisher;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Exercises retry claim recovery against Redis itself. A fresh manager has no
 * process-local in-flight state, so it must recover an expired processing claim
 * from Redis and deliver it again.
 */
@QuarkusTest
@TestProfile(RedisTaskQueueTestProfile.class)
@QuarkusTestResource(value = RedisTaskQueueTestResource.class, restrictToAnnotatedClass = true)
class RedisRetryManagerRecoveryIntegrationTest {

    private static final String RETRY_ZSET = "workflow:tasks:retry:zset";
    private static final String PROCESSING_ZSET = "workflow:tasks:retry:processing:zset";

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
    void freshManagerReclaimsExpiredRedisClaimAndRedeliversTenantAwareRetry() throws Exception {
        WorkflowRunId runId = WorkflowRunId.of("redis-retry-restart-run");
        TenantId tenantId = TenantId.of("redis-retry-restart-tenant");
        NodeId nodeId = NodeId.of("redis-retry-restart-node");
        int attempt = 4;
        String entry = tech.kayys.gamelan.scheduler.RetryEntries.encode(runId, tenantId, nodeId, attempt);

        CompletableFuture<Void> firstPublish = new CompletableFuture<>();
        CountDownLatch firstPublishStarted = new CountDownLatch(1);
        CountDownLatch redeliveryStarted = new CountDownLatch(1);
        AtomicInteger publishCount = new AtomicInteger();

        doAnswer(invocation -> {
            int invocationNumber = publishCount.incrementAndGet();
            if (invocationNumber == 1) {
                firstPublishStarted.countDown();
                // Simulate a process disappearing after its Redis claim but before
                // the publish/ack chain completes.
                return Uni.createFrom().completionStage(firstPublish);
            }
            redeliveryStarted.countDown();
            return Uni.createFrom().voidItem();
        }).when(eventPublisher).publishRetry(eq(runId), eq(tenantId), eq(nodeId), eq(attempt));

        RedisRetryManager firstManager = newManager(Duration.ofMillis(150));
        firstManager.scheduleRetry(runId, tenantId, nodeId, attempt, Duration.ZERO)
                .await().atMost(Duration.ofSeconds(5));

        firstManager.processRetryQueue();
        assertTrue(firstPublishStarted.await(5, TimeUnit.SECONDS),
                "the first manager should claim and begin publishing the due retry");
        assertEquals(1L, sortedSetCardinality(PROCESSING_ZSET));
        assertEquals(0L, sortedSetCardinality(RETRY_ZSET));

        // The first manager is intentionally abandoned with an unresolved publish.
        // Its in-memory inFlight guard is not shared with the replacement manager.
        Thread.sleep(250);
        RedisRetryManager restartedManager = newManager(Duration.ofMillis(150));
        restartedManager.processRetryQueue();

        assertTrue(redeliveryStarted.await(5, TimeUnit.SECONDS),
                "the fresh manager should restore the expired claim and redeliver it");
        awaitProcessingQueueDrained();

        assertEquals(2, publishCount.get(),
                "delivery is at-least-once when a process fails after claim and before acknowledgement");
        assertEquals(0L, sortedSetCardinality(PROCESSING_ZSET));
        assertEquals(0L, sortedSetCardinality(RETRY_ZSET));

        // Release the abandoned invocation only after observing successful redelivery.
        // Its late acknowledgement is harmless because the processing member is gone.
        firstPublish.complete(null);
    }

    private RedisRetryManager newManager(Duration claimTtl) {
        RedisRetryManager manager = new RedisRetryManager();
        manager.redis = redis;
        manager.eventPublisher = eventPublisher;
        manager.claimTtl = claimTtl;
        manager.batchSize = 10;
        return manager;
    }

    private long sortedSetCardinality(String key) {
        Response response = redis.execute("ZCARD", key).await().atMost(Duration.ofSeconds(5));
        return response.toLong();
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
                "successful redelivery should acknowledge the processing claim");
    }
}
