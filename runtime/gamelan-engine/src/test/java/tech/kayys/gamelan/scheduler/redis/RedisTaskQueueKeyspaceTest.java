package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

import org.junit.jupiter.api.Test;

class RedisTaskQueueKeyspaceTest {

    @Test
    void v1PreservesLegacyKeysAndConsumerGroup() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.legacy();

        assertEquals(RedisTaskQueueKeyspace.Version.V1, keyspace.version());
        assertEquals("workflow:tasks:stream", keyspace.streamKey());
        assertEquals("workflow:tasks:fencing", keyspace.fencingKey());
        assertEquals("gamelan-engine-group", keyspace.consumerGroup());
        assertNull(keyspace.delayedIndexKey());
        assertNull(keyspace.delayedPayloadKey());
    }

    @Test
    void v1KeepsLegacyKeysEvenWhenLogicalQueueNameIsProvided() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.resolve("V1", "billing", null);

        assertEquals("billing", keyspace.queueName());
        assertEquals(RedisTaskQueueKeyspace.LEGACY_STREAM_KEY, keyspace.streamKey());
        assertEquals(RedisTaskQueueKeyspace.LEGACY_CONSUMER_GROUP, keyspace.consumerGroup());
    }

    @Test
    void v2DerivesAllKeysFromOneQueueHashTag() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.resolve("v2", "billing-prod", null);

        assertEquals("gamelan:v2:{billing-prod}:tasks:stream", keyspace.streamKey());
        assertEquals("gamelan:v2:{billing-prod}:tasks:fencing", keyspace.fencingKey());
        assertEquals("gamelan:v2:{billing-prod}:tasks:delayed:index", keyspace.delayedIndexKey());
        assertEquals("gamelan:v2:{billing-prod}:tasks:delayed:payload", keyspace.delayedPayloadKey());
        assertEquals("gamelan-engine-group:v2:billing-prod", keyspace.consumerGroup());

        int expectedSlot = redisClusterSlot(keyspace.streamKey());
        assertEquals(expectedSlot, redisClusterSlot(keyspace.fencingKey()));
        assertEquals(expectedSlot, redisClusterSlot(keyspace.delayedIndexKey()));
        assertEquals(expectedSlot, redisClusterSlot(keyspace.delayedPayloadKey()));
    }

    @Test
    void explicitConsumerGroupOverridesVersionDefault() {
        RedisTaskQueueKeyspace keyspace = RedisTaskQueueKeyspace.resolve("v2", "default", "worker-group");

        assertEquals("worker-group", keyspace.consumerGroup());
    }

    @Test
    void rejectsUnknownVersion() {
        assertThrows(IllegalArgumentException.class,
                () -> RedisTaskQueueKeyspace.resolve("v3", "default", null));
    }

    @Test
    void rejectsUnsafeQueueNames() {
        assertThrows(IllegalArgumentException.class,
                () -> RedisTaskQueueKeyspace.resolve("v2", "{tenant}:x", null));
        assertThrows(IllegalArgumentException.class,
                () -> RedisTaskQueueKeyspace.resolve("v2", " ", null));
        assertThrows(IllegalArgumentException.class,
                () -> RedisTaskQueueKeyspace.resolve("v2", "x".repeat(65), null));
    }

    @Test
    void rejectsUnsafeConsumerGroupOverride() {
        assertThrows(IllegalArgumentException.class,
                () -> RedisTaskQueueKeyspace.resolve("v2", "default", "group with spaces"));
    }

    private static int redisClusterSlot(String key) {
        int open = key.indexOf('{');
        int close = open < 0 ? -1 : key.indexOf('}', open + 1);
        String hashInput = open >= 0 && close > open + 1
                ? key.substring(open + 1, close)
                : key;
        byte[] bytes = hashInput.getBytes(StandardCharsets.UTF_8);
        int crc = 0;
        for (byte value : bytes) {
            crc ^= (value & 0xff) << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 0x8000) != 0 ? (crc << 1) ^ 0x1021 : crc << 1;
            }
            crc &= 0xffff;
        }
        return crc % 16384;
    }
}
