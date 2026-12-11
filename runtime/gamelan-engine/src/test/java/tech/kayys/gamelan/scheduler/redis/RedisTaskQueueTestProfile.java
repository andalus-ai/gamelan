package tech.kayys.gamelan.scheduler.redis;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

/**
 * Activates the Redis queue alternative during Quarkus augmentation.
 *
 * <p>{@code IfBuildProperty} is evaluated while the test application is built,
 * before Quarkus test resources contribute runtime connection properties. A
 * test profile makes the scheduler mode available at the required build-time.</p>
 */
public class RedisTaskQueueTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "gamelan.scheduler.mode", "redis",
                "gamelan.task-worker.enabled", "false",
                "gamelan.task-queue.redis.consumer-group", "gamelan-engine-group");
    }
}
