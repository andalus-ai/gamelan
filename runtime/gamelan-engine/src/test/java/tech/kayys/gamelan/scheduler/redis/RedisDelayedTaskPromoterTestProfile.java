package tech.kayys.gamelan.scheduler.redis;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

/**
 * Boots the real Redis queue and delayed promoter together against the
 * Testcontainers Redis fixture.
 */
public class RedisDelayedTaskPromoterTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "gamelan.scheduler.mode", "redis",
                "gamelan.task-worker.enabled", "false",
                "gamelan.task-queue.redis.keyspace.version", "v2",
                "gamelan.task-queue.redis.queue-name", "promoter-it",
                "gamelan.task-queue.redis.consumer-group", "gamelan-promoter-it",
                "gamelan.task-queue.redis.delayed.enabled", "true",
                "gamelan.task-queue.redis.delayed.promotion-interval", "25ms",
                "gamelan.task-queue.redis.delayed.promotion-batch-size", "10");
    }
}
