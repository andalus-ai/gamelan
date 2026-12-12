package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.redis.client.RedisAPI;
import io.vertx.redis.client.Response;

/** Focused lifecycle tests for the Redis delayed-task promoter. */
class RedisDelayedTaskPromoterTest {

    @Test
    void stopCancelsAnInFlightRedisPromotion() {
        AtomicBoolean cancelled = new AtomicBoolean();
        RedisAPI redisApi = mock(RedisAPI.class);
        when(redisApi.eval(anyString())).thenReturn(
                Uni.createFrom().<Response>emitter(emitter ->
                        emitter.onTermination(() -> cancelled.set(true))));

        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.triggerPromotion();
        promoter.stop();

        assertTrue(cancelled.get(), "shutdown must cancel the active Redis subscription");
    }

    @Test
    void synchronousRedisFailureReleasesTheSingleFlightGuard() {
        RedisAPI redisApi = mock(RedisAPI.class);
        when(redisApi.eval(anyString())).thenThrow(new IllegalStateException("client unavailable"));
        RedisDelayedTaskPromotionMetrics metrics = mock(RedisDelayedTaskPromotionMetrics.class);
        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.metrics = metrics;

        promoter.triggerPromotion();
        promoter.triggerPromotion();

        verify(redisApi, times(2)).eval(anyString());
        verify(metrics, times(2)).recordFailure(anyLong());
    }

    private RedisDelayedTaskPromoter configuredPromoter(RedisAPI redisApi) {
        RedisDelayedTaskPromoter promoter = new RedisDelayedTaskPromoter();
        promoter.redisApi = redisApi;
        promoter.metrics = mock(RedisDelayedTaskPromotionMetrics.class);
        promoter.enabled = true;
        promoter.promotionBatchSize = 10;
        promoter.queueName = "lifecycle-test";
        promoter.keyspace = RedisTaskQueueKeyspace.resolve("v2", "lifecycle-test", null);
        return promoter;
    }
}
