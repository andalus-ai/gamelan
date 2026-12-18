package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.vertx.mutiny.redis.client.RedisAPI;

import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Verifies the CDI-managed delayed promoter starts with the Redis runtime and
 * moves a deferred task back to the ready stream without manual script calls.
 */
@QuarkusTest
@TestProfile(RedisDelayedTaskPromoterTestProfile.class)
@QuarkusTestResource(value = RedisDelayedTaskPromoterTestResource.class, restrictToAnnotatedClass = true)
class RedisDelayedTaskPromoterQuarkusTest {

    private static final RedisTaskQueueKeyspace KEYSPACE =
            RedisTaskQueueKeyspace.resolve("v2", "promoter-it", "gamelan-promoter-it");

    @Inject
    RedisTaskQueue queue;

    @Inject
    RedisDelayedTaskPromoter promoter;

    @Inject
    RedisAPI redisApi;

    @Inject
    ReactiveRedisDataSource redis;

    @BeforeEach
    void resetRedisAndCreateConsumerGroup() {
        redisApi.flushdb(List.of()).await().atMost(Duration.ofSeconds(10));
        redis.stream(String.class, String.class, NodeExecutionTask.class)
                .xgroupCreate(
                        KEYSPACE.streamKey(),
                        KEYSPACE.consumerGroup(),
                        "0",
                        new XGroupCreateArgs().mkstream())
                .await().atMost(Duration.ofSeconds(10));
    }

    @Test
    void cdiManagedPromoterReturnsDeferredTaskToReadyQueue() {
        assertTrue(promoter.enabled, "the Quarkus test profile must enable the CDI-managed delayed promoter");
        assertNotNull(promoter.keyspace, "the CDI-managed promoter must resolve its Redis keyspace at startup");
        NodeExecutionTask original = new NodeExecutionTask(
                WorkflowRunId.of("redis-promoter-quarkus-run"),
                NodeId.of("redis-promoter-quarkus-node"),
                1,
                null,
                Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent", "business-value", "promoter-cdi-round-trip"),
                RetryPolicy.none());

        queue.enqueue(original).await().atMost(Duration.ofSeconds(10));

        var firstDelivery = queue.consume()
                .collect().first()
                .await().atMost(Duration.ofSeconds(10));
        assertNotNull(firstDelivery);
        assertEquals(original.runId(), firstDelivery.task().runId());

        queue.defer(firstDelivery, Duration.ofMillis(150), "integration-delay")
                .await().atMost(Duration.ofSeconds(10));

        // This waits on the real Redis consumer path. Only the CDI-started
        // promoter can move the due payload back into the ready stream.
        var promotedDelivery = queue.consume()
                .collect().first()
                .await().atMost(Duration.ofSeconds(15));

        assertNotNull(promotedDelivery);
        assertEquals(original.runId(), promotedDelivery.task().runId());
        assertEquals(original.nodeId(), promotedDelivery.task().nodeId());
        assertEquals("promoter-cdi-round-trip", promotedDelivery.task().context().get("business-value"));
        assertEquals(firstDelivery.deliveryAttempt() + 1, promotedDelivery.deliveryAttempt());
        assertEquals(1, promotedDelivery.deferCount());
        assertEquals("integration-delay", promotedDelivery.lastDeferReason());
        assertTrue(promotedDelivery.deliveryAttempt() > 1);

        queue.acknowledge(promotedDelivery).await().atMost(Duration.ofSeconds(10));
    }
}
