package tech.kayys.gamelan.scheduler.redis;

import java.util.HashMap;
import java.util.Map;

/** Adds the delayed-promotion runtime switch to the isolated Redis fixture. */
public class RedisDelayedTaskPromoterTestResource extends RedisTaskQueueTestResource {

    @Override
    public Map<String, String> start() {
        Map<String, String> config = new HashMap<>(super.start());
        config.put("gamelan.task-queue.redis.delayed.enabled", "true");
        return Map.copyOf(config);
    }
}
