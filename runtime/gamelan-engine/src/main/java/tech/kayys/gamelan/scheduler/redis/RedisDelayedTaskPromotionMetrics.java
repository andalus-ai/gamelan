package tech.kayys.gamelan.scheduler.redis;

import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Aggregate Micrometer instruments for the Redis durable delayed-task promoter.
 *
 * <p>Metrics intentionally have no queue/tenant tags to avoid unbounded time-series
 * cardinality in deployments with dynamically named queues.</p>
 */
@ApplicationScoped
public class RedisDelayedTaskPromotionMetrics {

    static final String PROMOTED = "gamelan.redis.delayed.promoted";
    static final String MISSING_PAYLOADS = "gamelan.redis.delayed.missing.payloads";
    static final String FAILURES = "gamelan.redis.delayed.promotion.failures";
    static final String DURATION = "gamelan.redis.delayed.promotion.duration";

    private final MeterRegistry registry;

    @Inject
    public RedisDelayedTaskPromotionMetrics(MeterRegistry registry) {
        this.registry = registry;
        // Publish zero-valued instruments before the first promotion event so
        // dashboards can distinguish an idle promoter from a missing metric.
        registry.counter(PROMOTED);
        registry.counter(MISSING_PAYLOADS);
        registry.counter(FAILURES);
        registry.timer(DURATION);
    }

    public void recordSuccess(long promoted, long missingPayloads, long elapsedNanos) {
        if (promoted > 0) {
            registry.counter(PROMOTED).increment(promoted);
        }
        if (missingPayloads > 0) {
            registry.counter(MISSING_PAYLOADS).increment(missingPayloads);
        }
        recordDuration(elapsedNanos);
    }

    public void recordFailure(long elapsedNanos) {
        registry.counter(FAILURES).increment();
        recordDuration(elapsedNanos);
    }

    private void recordDuration(long elapsedNanos) {
        registry.timer(DURATION).record(Math.max(0L, elapsedNanos), TimeUnit.NANOSECONDS);
    }
}
