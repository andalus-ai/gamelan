package tech.kayys.gamelan.scheduler.redis;

import static tech.kayys.gamelan.engine.executor.ExecutorSelectionRejectionReasons.CAPACITY_SATURATED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.nio.charset.StandardCharsets;

import io.quarkus.redis.datasource.codecs.Codec;
import io.quarkus.redis.datasource.codecs.Codecs;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.scheduler.TaskQueue;
import tech.kayys.gamelan.scheduler.TaskQueueMetadata;

class RedisTaskQueueMetadataTest {

    private static final Instant FIRST_SEEN = Instant.parse("2026-05-29T00:00:00Z");
    private static final Instant NOW = Instant.parse("2026-05-29T00:01:00Z");

    @Test
    void deliveryPayloadAddsQueueMetadataToLegacyTasks() {
        NodeExecutionTask task = task(Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent"));

        NodeExecutionTask delivered = RedisTaskQueue.deliveryPayload(task, FIRST_SEEN);

        assertEquals(1, delivered.context().get(TaskQueueMetadata.DELIVERY_ATTEMPT_KEY));
        assertEquals(0, delivered.context().get(TaskQueueMetadata.DEFER_COUNT_KEY));
        assertEquals(FIRST_SEEN.toString(), delivered.context().get(TaskQueueMetadata.FIRST_SEEN_AT_KEY));
        assertEquals("agent", delivered.context().get(NodeExecutionTask.NODE_TYPE_KEY));
        assertEquals(task.runId(), delivered.runId());
        assertEquals(task.nodeId(), delivered.nodeId());
        assertEquals(task.attempt(), delivered.attempt());
        assertSame(task.token(), delivered.token());
        assertEquals(task.retryPolicy(), delivered.retryPolicy());
    }

    @Test
    void deliveryPayloadPreservesExistingQueueMetadata() {
        NodeExecutionTask task = taskWithQueueMetadata(4, 2, FIRST_SEEN, CAPACITY_SATURATED);

        NodeExecutionTask delivered = RedisTaskQueue.deliveryPayload(task, NOW);

        assertEquals(4, delivered.context().get(TaskQueueMetadata.DELIVERY_ATTEMPT_KEY));
        assertEquals(2, delivered.context().get(TaskQueueMetadata.DEFER_COUNT_KEY));
        assertEquals(FIRST_SEEN.toString(), delivered.context().get(TaskQueueMetadata.FIRST_SEEN_AT_KEY));
        assertEquals(CAPACITY_SATURATED, delivered.context().get(TaskQueueMetadata.LAST_DEFER_REASON_KEY));
    }

    @Test
    void queuedTaskNormalizesLegacyStreamPayloads() {
        TaskQueue.QueuedTask queuedTask = RedisTaskQueue.queuedTask(
                " redis-message-1 ",
                task(Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent")),
                FIRST_SEEN);

        assertEquals("redis-message-1", queuedTask.messageId());
        assertEquals(1, queuedTask.deliveryAttempt());
        assertEquals(0, queuedTask.deferCount());
        assertEquals(FIRST_SEEN, queuedTask.firstSeenAt());
        assertEquals("redis-message-1", queuedTask.leaseId());
        assertEquals(NOW.plus(Duration.ofMinutes(5)), RedisTaskQueue.queuedTask(
                "redis-message-1",
                task(Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent")),
                NOW,
                false,
                Duration.ofMinutes(5)).leaseExpiresAt());
    }

    @Test
    void reclaimedQueuedTaskIncrementsDeliveryAttempt() {
        TaskQueue.QueuedTask queuedTask = RedisTaskQueue.queuedTask(
                "redis-message-1",
                taskWithQueueMetadata(4, 2, FIRST_SEEN, CAPACITY_SATURATED),
                NOW,
                true,
                Duration.ofMinutes(7));

        assertEquals(5, queuedTask.deliveryAttempt());
        assertEquals(2, queuedTask.deferCount());
        assertEquals(FIRST_SEEN, queuedTask.firstSeenAt());
        assertEquals(CAPACITY_SATURATED, queuedTask.lastDeferReason());
        assertEquals("redis-message-1", queuedTask.leaseId());
        assertEquals(NOW.plus(Duration.ofMinutes(7)), queuedTask.leaseExpiresAt());
    }

    @Test
    void queuedTaskPreservesAllocatedFencingTokenAcrossRedeliveryMetadata() {
        TaskQueue.QueuedTask firstDelivery = RedisTaskQueue.queuedTask(
                "redis-message-2",
                task(Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent")),
                NOW,
                false,
                Duration.ofMinutes(5),
                41L);

        TaskQueue.QueuedTask reclaimedDelivery = RedisTaskQueue.queuedTask(
                "redis-message-2",
                firstDelivery.task(),
                NOW.plusSeconds(10),
                true,
                Duration.ofMinutes(5),
                42L);

        assertTrue(firstDelivery.hasFencingToken());
        assertEquals(41L, firstDelivery.fencingToken());
        assertEquals(42L, reclaimedDelivery.fencingToken());
        assertEquals(2, reclaimedDelivery.deliveryAttempt());
    }

    @Test
    void reclaimedLegacyQueuedTaskStartsAtSecondDeliveryAttempt() {
        TaskQueue.QueuedTask queuedTask = RedisTaskQueue.queuedTask(
                "redis-message-1",
                task(Map.of(NodeExecutionTask.NODE_TYPE_KEY, "agent")),
                FIRST_SEEN,
                true);

        assertEquals(2, queuedTask.deliveryAttempt());
        assertEquals(0, queuedTask.deferCount());
        assertEquals(FIRST_SEEN, queuedTask.firstSeenAt());
    }

    @Test
    void redisLeaseRenewalScriptChecksOwnerAndIdleTimeAtomically() {
        List<String> command = RedisTaskQueueScripts.renewLeaseCommand(
                " redis-message-1 ",
                " consumer-1 ",
                7L,
                Duration.ofMinutes(5));

        assertTrue(command.get(0).contains("XPENDING"));
        assertTrue(command.get(0).contains("HGET"));
        assertTrue(command.get(0).contains("XCLAIM"));
        assertEquals("2", command.get(1));
        assertEquals(RedisTaskQueue.STREAM_KEY, command.get(2));
        assertEquals(RedisTaskQueue.FENCING_KEY, command.get(3));
        assertEquals(RedisTaskQueue.GROUP_NAME, command.get(4));
        assertEquals("redis-message-1", command.get(5));
        assertEquals("consumer-1", command.get(6));
        assertEquals("7", command.get(7));
        assertEquals("300000", command.get(8));
    }

    @Test
    void redisLeaseRenewalScriptRejectsInvalidArguments() {
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.renewLeaseCommand("", "consumer-1", 1L, Duration.ofMinutes(1)));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.renewLeaseCommand("message-1", "consumer-1", 1L, Duration.ZERO));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.renewLeaseCommand("message-1", "consumer-1", 0L, Duration.ofMinutes(1)));
    }

    @Test
    void unfencedAcknowledgementCommandUsesExpectedKeysAndArguments() {
        List<String> command = RedisTaskQueueScripts.acknowledgeUnfencedCommand(" redis-message-1 ");

        assertTrue(command.get(0).contains("XACK"));
        assertEquals("2", command.get(1));
        assertEquals(RedisTaskQueue.STREAM_KEY, command.get(2));
        assertEquals(RedisTaskQueue.FENCING_KEY, command.get(3));
        assertEquals(RedisTaskQueue.GROUP_NAME, command.get(4));
        assertEquals("redis-message-1", command.get(5));
    }

    @Test
    void fencedDeferCommandUsesExpectedKeysAndArguments() {
        List<String> command = RedisTaskQueueScripts.deferFencedCommand(
                " redis-message-1 ",
                " consumer-1 ",
                17L,
                Duration.ofSeconds(30),
                "{\"task\":\"replacement\"}");

        assertTrue(command.get(0).contains("XADD"));
        assertTrue(command.get(0).contains("XACK"));
        assertEquals("2", command.get(1));
        assertEquals(RedisTaskQueue.STREAM_KEY, command.get(2));
        assertEquals(RedisTaskQueue.FENCING_KEY, command.get(3));
        assertEquals(RedisTaskQueue.GROUP_NAME, command.get(4));
        assertEquals("redis-message-1", command.get(5));
        assertEquals("consumer-1", command.get(6));
        assertEquals("17", command.get(7));
        assertEquals("30000", command.get(8));
        assertEquals("{\"task\":\"replacement\"}", command.get(9));
    }

    @Test
    void v2LuaCommandsUseOnlyKeysFromTheResolvedKeyspace() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.resolve("v2", "billing", null);

        List<List<String>> commands = List.of(
                RedisTaskQueueScripts.allocateFencingTokenCommand(keyspace, "message-1", "consumer-1"),
                RedisTaskQueueScripts.acknowledgeUnfencedCommand(keyspace, "message-1"),
                RedisTaskQueueScripts.acknowledgeFencedCommand(keyspace, "message-1", "consumer-1", 9L),
                RedisTaskQueueScripts.renewFencedCommand(
                        keyspace, "message-1", "consumer-1", 9L, Duration.ofMinutes(2)),
                RedisTaskQueueScripts.deferFencedCommand(
                        keyspace, "message-1", "consumer-1", 9L, Duration.ofMinutes(2), "exact-payload"));

        for (List<String> command : commands) {
            assertEquals(keyspace.streamKey(), command.get(2));
            assertEquals(keyspace.fencingKey(), command.get(3));
            assertEquals(keyspace.consumerGroup(), command.get(4));
        }
        assertTrue(commands.stream().allMatch(command -> command.get(2).contains("{billing}")));
        assertTrue(commands.stream().allMatch(command -> command.get(3).contains("{billing}")));
    }

    @Test
    void delayedLuaCommandsRequireV2AndUseTheSameSlotKeyspace() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.resolve("v2", "billing", null);

        List<String> defer = RedisTaskQueueScripts.deferDelayedFencedCommand(
                keyspace,
                "message-1",
                "consumer-1",
                41L,
                Duration.ofSeconds(30),
                1_900_000_000_000L,
                "delayed-1",
                "  exact-payload  ");
        assertEquals("4", defer.get(1));
        assertEquals(keyspace.streamKey(), defer.get(2));
        assertEquals(keyspace.fencingKey(), defer.get(3));
        assertEquals(keyspace.delayedIndexKey(), defer.get(4));
        assertEquals(keyspace.delayedPayloadKey(), defer.get(5));
        assertEquals(keyspace.consumerGroup(), defer.get(6));
        assertEquals("  exact-payload  ", defer.get(13));

        List<String> promote = RedisTaskQueueScripts.promoteDelayedCommand(
                keyspace, 1_900_000_000_000L, 25);
        assertEquals("3", promote.get(1));
        assertEquals(keyspace.streamKey(), promote.get(2));
        assertEquals(keyspace.delayedIndexKey(), promote.get(3));
        assertEquals(keyspace.delayedPayloadKey(), promote.get(4));
        assertEquals("1900000000000", promote.get(5));
        assertEquals("25", promote.get(6));

        assertTrue(defer.get(2).contains("{billing}"));
        assertTrue(defer.get(3).contains("{billing}"));
        assertTrue(defer.get(4).contains("{billing}"));
        assertTrue(defer.get(5).contains("{billing}"));
        assertTrue(promote.get(2).contains("{billing}"));
        assertTrue(promote.get(3).contains("{billing}"));
        assertTrue(promote.get(4).contains("{billing}"));
    }

    @Test
    void delayedLuaCommandsRejectLegacyKeyspaceAndInvalidBounds() {
        RedisTaskQueueKeyspace v1 = RedisTaskQueueKeyspace.legacy();
        RedisTaskQueueKeyspace v2 = RedisTaskQueueKeyspace.resolve("v2", "default", null);

        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.promoteDelayedCommand(v1, 1L, 10));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.promoteDelayedCommand(v2, 1L, 10_001));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.deferDelayedFencedCommand(
                        v2, "message-1", "consumer-1", 1L, Duration.ofSeconds(1),
                        -1L, "delayed-1", "payload"));
    }

    @Test
    void deferredPayloadUsesTheRegisteredRedisDatasourceCodec() {
        NodeExecutionTask task = taskWithQueueMetadata(3, 1, FIRST_SEEN, CAPACITY_SATURATED);

        String serialized = RedisTaskQueue.serializePayload(task);
        Codec codec = Codecs.getDefaultCodecFor(NodeExecutionTask.class);
        NodeExecutionTask decoded = (NodeExecutionTask) codec.decode(serialized.getBytes(StandardCharsets.UTF_8));

        assertEquals(task.runId(), decoded.runId());
        assertEquals(task.nodeId(), decoded.nodeId());
        assertEquals(task.context(), decoded.context());
        assertEquals(task.attempt(), decoded.attempt());
    }

    private static NodeExecutionTask taskWithQueueMetadata(
            int deliveryAttempt,
            int deferCount,
            Instant firstSeen,
            String lastDeferReason) {
        Map<String, Object> context = new HashMap<>();
        context.put(NodeExecutionTask.NODE_TYPE_KEY, "agent");
        context.put(TaskQueueMetadata.DELIVERY_ATTEMPT_KEY, deliveryAttempt);
        context.put(TaskQueueMetadata.DEFER_COUNT_KEY, deferCount);
        context.put(TaskQueueMetadata.FIRST_SEEN_AT_KEY, firstSeen.toString());
        context.put(TaskQueueMetadata.LAST_DEFER_REASON_KEY, lastDeferReason);
        return task(context);
    }

    private static NodeExecutionTask task(Map<String, Object> context) {
        return new NodeExecutionTask(
                WorkflowRunId.of("redis-run"),
                NodeId.of("redis-node"),
                1,
                null,
                context,
                RetryPolicy.none());
    }
}
