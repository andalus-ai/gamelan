package tech.kayys.gamelan.scheduler.redis;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

/**
 * Enables the build-time selected Redis queue only for its adapter lifecycle test.
 */
public class RedisTaskQueueTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of("gamelan.scheduler.mode", "redis");
    }
}
