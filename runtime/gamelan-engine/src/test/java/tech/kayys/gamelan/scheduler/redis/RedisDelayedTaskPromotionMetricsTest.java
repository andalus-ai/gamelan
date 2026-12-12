package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class RedisDelayedTaskPromotionMetricsTest {

    @Test
    void recordsPromotedAndMissingPayloadCountsAndDuration() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RedisDelayedTaskPromotionMetrics metrics = new RedisDelayedTaskPromotionMetrics(registry);

        metrics.recordSuccess(7, 2, 15_000_000L);

        assertEquals(7.0, registry.get(RedisDelayedTaskPromotionMetrics.PROMOTED).counter().count());
        assertEquals(2.0, registry.get(RedisDelayedTaskPromotionMetrics.MISSING_PAYLOADS).counter().count());
        assertEquals(0.0, registry.get(RedisDelayedTaskPromotionMetrics.FAILURES).counter().count());
        assertEquals(1L, registry.get(RedisDelayedTaskPromotionMetrics.DURATION).timer().count());
        assertEquals(15_000_000L, registry.get(RedisDelayedTaskPromotionMetrics.DURATION).timer().totalTime(TimeUnit.NANOSECONDS), 1L);
    }

    @Test
    void recordsFailuresAndDurationWithoutIncrementingTaskCounters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RedisDelayedTaskPromotionMetrics metrics = new RedisDelayedTaskPromotionMetrics(registry);

        metrics.recordFailure(5_000_000L);

        assertEquals(1.0, registry.get(RedisDelayedTaskPromotionMetrics.FAILURES).counter().count());
        assertEquals(0.0, registry.get(RedisDelayedTaskPromotionMetrics.PROMOTED).counter().count());
        assertEquals(0.0, registry.get(RedisDelayedTaskPromotionMetrics.MISSING_PAYLOADS).counter().count());
        assertEquals(1L, registry.get(RedisDelayedTaskPromotionMetrics.DURATION).timer().count());
    }
}
