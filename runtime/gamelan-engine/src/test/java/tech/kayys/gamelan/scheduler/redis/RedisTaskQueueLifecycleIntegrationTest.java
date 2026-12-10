package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.redis.datasource.ReactiveRedisDataSource;
import io.quarkus.redis.datasource.stream.XGroupCreateArgs;
import io.vertx.mutiny.redis.client.RedisAPI;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;

import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.scheduler.TaskQueueMetadata;

/**
 * Exercises enqueue, typed Redis stream decoding, atomic defer, and re-consumption
 * through the production RedisTaskQueue adapter and its configured Redis codec.
 */
@QuarkusTest
@TestProfile(RedisTaskQueueTestProfile.class)
@QuarkusTestResource(value = RedisTaskQueueTestResource.class, restrictToAnnotatedClass = true)
class RedisTaskQueueLifecycleIntegrationTest {

    @Inject
    RedisTaskQueue queue;

    @Inject
    RedisAPI redisApi;

    @Inject
    ReactiveRedisDataSource redis;

    @BeforeEach
    void resetConnectedRedisDatabase() {
        // Reset the exact Redis connection used by the application, rather than
        // relying only on the Testcontainers-side endpoint being the configured one.
        redisApi.flushdb(List.of()).await().atMost(Duration.ofSeconds(10));
        redis.stream(String.class, String.class, NodeExecutionTask.class)
                .xgroupCreate(
                        RedisTaskQueue.STREAM_KEY,
                        RedisTaskQueue.GROUP_NAME,
                        "0",
                        new XGroupCreateArgs().mkstream())
                .await().atMost(Duration.ofSeconds(10));
    }

    @Test
    void enqueueConsumeDeferAndConsumeReplacementUsesConfiguredRedisCodec() {
        NodeExecutionTask original = new NodeExecutionTask(
                WorkflowRunId.of("redis-adapter-lifecycle-run"),
                NodeId.of("redis-adapter-lifecycle-node"),
                1,
                null,
                Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent", "business-value", "codec-round-trip"),
                RetryPolicy.none());

        queue.enqueue(original).await().atMost(Duration.ofSeconds(10));

        var firstDelivery = queue.consume()
                .collect().first()
                .await().atMost(Duration.ofSeconds(10));
        assertNotNull(firstDelivery);
        assertEquals(original.runId(), firstDelivery.task().runId());
        assertEquals(original.nodeId(), firstDelivery.task().nodeId());
        assertEquals("codec-round-trip", firstDelivery.task().context().get("business-value"));
        assertTrue(firstDelivery.deliveryAttempt() >= 1,
                "delivery attempt must be initialized before a task is exposed");
        assertEquals(0, firstDelivery.deferCount());

        queue.defer(firstDelivery, Duration.ZERO, "capacity-saturated")
                .await().atMost(Duration.ofSeconds(10));

        var replacement = queue.consume()
                .collect().first()
                .await().atMost(Duration.ofSeconds(10));
        assertNotNull(replacement);
        assertNotEquals(firstDelivery.messageId(), replacement.messageId());
        assertEquals(original.runId(), replacement.task().runId());
        assertEquals(original.nodeId(), replacement.task().nodeId());
        assertEquals("codec-round-trip", replacement.task().context().get("business-value"));
        assertEquals(firstDelivery.deliveryAttempt() + 1, replacement.deliveryAttempt(),
                "deferring a delivery must advance its attempt exactly once");
        assertEquals(1, replacement.deferCount());
        assertEquals("capacity-saturated", replacement.lastDeferReason());

        queue.acknowledge(replacement).await().atMost(Duration.ofSeconds(10));
    }
}
