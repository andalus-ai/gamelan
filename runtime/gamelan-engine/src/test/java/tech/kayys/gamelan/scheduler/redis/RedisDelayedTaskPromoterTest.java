package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.redis.client.RedisAPI;
import io.vertx.redis.client.Response;

/** Focused lifecycle tests for the Redis delayed-task promoter. */
class RedisDelayedTaskPromoterTest {

    @Test
    void disabledFeatureDoesNotCreateSchedulerOrTouchRedis() {
        RedisAPI redisApi = mock(RedisAPI.class);
        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.enabled = false;

        promoter.start();
        promoter.stop();

        verifyNoInteractions(redisApi);
    }

    @Test
    void enabledFeatureRejectsLegacyV1KeyspaceBeforeStartingScheduler() {
        RedisAPI redisApi = mock(RedisAPI.class);
        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.keyspaceVersion = "v1";

        assertThrows(IllegalStateException.class, promoter::start);
        verifyNoInteractions(redisApi);
    }

    @Test
    void startSchedulesPromotionAndStopCancelsItsActiveSubscription() throws Exception {
        CountDownLatch promotionStarted = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        RedisAPI redisApi = mock(RedisAPI.class);
        when(redisApi.eval(anyList())).thenReturn(
                Uni.createFrom().<Response>emitter(emitter -> {
                    promotionStarted.countDown();
                    emitter.onTermination(() -> cancelled.set(true));
                }));

        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.promotionInterval = Duration.ofHours(1);
        promoter.start();

        assertTrue(promotionStarted.await(5, TimeUnit.SECONDS),
                "startup should schedule an immediate promotion attempt");
        promoter.stop();

        assertTrue(cancelled.get(), "shutdown must cancel the scheduled Redis subscription");
    }

    @Test
    void stopCancelsAnInFlightRedisPromotion() throws Exception {
        CountDownLatch promotionStarted = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        RedisAPI redisApi = mock(RedisAPI.class);
        when(redisApi.eval(anyList())).thenReturn(
                Uni.createFrom().<Response>emitter(emitter -> {
                    promotionStarted.countDown();
                    emitter.onTermination(() -> cancelled.set(true));
                }));

        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.promotionInterval = Duration.ofHours(1);
        promoter.start();

        assertTrue(promotionStarted.await(5, TimeUnit.SECONDS),
                "promoter should have an active Redis request before shutdown");
        promoter.stop();

        assertTrue(cancelled.get(), "shutdown must cancel the active Redis subscription");
    }

    @Test
    void synchronousRedisFailureReleasesTheSingleFlightGuard() throws Exception {
        CountDownLatch failures = new CountDownLatch(2);
        RedisAPI redisApi = mock(RedisAPI.class);
        when(redisApi.eval(anyList())).thenAnswer(invocation -> {
            failures.countDown();
            throw new IllegalStateException("client unavailable");
        });
        RedisDelayedTaskPromotionMetrics metrics = mock(RedisDelayedTaskPromotionMetrics.class);
        RedisDelayedTaskPromoter promoter = configuredPromoter(redisApi);
        promoter.metrics = metrics;
        promoter.promotionInterval = Duration.ofMillis(25);

        promoter.start();
        assertTrue(failures.await(5, TimeUnit.SECONDS),
                "a synchronous failure must release the guard for the next scheduled poll");
        promoter.stop();

        verify(redisApi, times(2)).eval(anyList());
        verify(metrics, times(2)).recordFailure(org.mockito.ArgumentMatchers.anyLong());
    }

    private RedisDelayedTaskPromoter configuredPromoter(RedisAPI redisApi) {
        RedisDelayedTaskPromoter promoter = new RedisDelayedTaskPromoter();
        promoter.redisApi = redisApi;
        promoter.metrics = mock(RedisDelayedTaskPromotionMetrics.class);
        promoter.consumerGroupOverride = Optional.empty();
        promoter.enabled = true;
        promoter.promotionInterval = Duration.ofMillis(250);
        promoter.promotionBatchSize = 10;
        promoter.keyspaceVersion = "v2";
        promoter.queueName = "lifecycle-test";
        return promoter;
    }
}
