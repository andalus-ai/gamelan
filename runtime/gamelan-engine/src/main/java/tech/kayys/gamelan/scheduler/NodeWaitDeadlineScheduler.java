package tech.kayys.gamelan.scheduler;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import io.quarkus.scheduler.Scheduled;
import io.smallrye.mutiny.subscription.Cancellable;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.SystemClock;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;
import tech.kayys.gamelan.scheduler.NodeWaitDeadlineRecoveryService.SweepResult;

/**
 * Quarkus hosting adapter for persisted node-wait deadline recovery.
 * The scheduler is only a wake-up mechanism; persisted deadlines remain
 * authoritative and every candidate is revalidated by the run manager.
 */
@ApplicationScoped
public class NodeWaitDeadlineScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(NodeWaitDeadlineScheduler.class);

    private final Object lifecycleLock = new Object();
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final AtomicReference<GlobalDueNodeWaitCursor> cursor =
            new AtomicReference<>(GlobalDueNodeWaitCursor.start());
    private final AtomicReference<Cancellable> activeSubscription = new AtomicReference<>();
    private final AtomicReference<Instant> lastStartedAt = new AtomicReference<>();
    private final AtomicReference<Instant> lastCompletedAt = new AtomicReference<>();
    private final AtomicReference<String> lastError = new AtomicReference<>();
    private final AtomicReference<Integer> lastExpiredCount = new AtomicReference<>(0);

    @Inject
    NodeWaitDeadlineRecoveryService recoveryService;

    @Inject
    SystemClock clock;

    @ConfigProperty(name = "gamelan.workflow.node-wait.deadline.schedule.enabled", defaultValue = "false")
    boolean enabled;

    @ConfigProperty(name = "gamelan.workflow.node-wait.deadline.schedule.page-size", defaultValue = "100")
    int pageSize;

    @ConfigProperty(name = "gamelan.workflow.node-wait.deadline.schedule.max-pages-per-tick", defaultValue = "10")
    int maxPagesPerTick;

    void onStart(@Observes StartupEvent ignored) {
        triggerSweep("startup-recovery");
    }

    @Scheduled(every = "{gamelan.workflow.node-wait.deadline.schedule.interval:5s}")
    void runScheduledSweep() {
        triggerSweep("periodic");
    }

    public SchedulerStatus status() {
        return new SchedulerStatus(
                enabled,
                running.get(),
                cursor.get(),
                lastStartedAt.get(),
                lastCompletedAt.get(),
                lastExpiredCount.get(),
                lastError.get());
    }

    private void triggerSweep(String reason) {
        if (!enabled) {
            return;
        }
        synchronized (lifecycleLock) {
            if (stopping.get() || !running.compareAndSet(false, true)) {
                return;
            }

            lastStartedAt.set(clock.now());
            lastError.set(null);
            try {
                Cancellable subscription = recoveryService
                        .runBatch(cursor.get(), pageSize, maxPagesPerTick)
                        .subscribe().with(
                                this::recordResult,
                                error -> recordFailure(reason, error));

                // A Uni may complete synchronously during subscribe(). Do not
                // retain its already-completed Cancellable as the active sweep.
                if (running.get() && !stopping.get()) {
                    activeSubscription.set(subscription);
                } else {
                    subscription.cancel();
                }
            } catch (Throwable error) {
                recordFailure(reason, error);
            }
        }
    }

    private void recordResult(SweepResult result) {
        synchronized (lifecycleLock) {
            if (stopping.get()) {
                activeSubscription.set(null);
                running.set(false);
                return;
            }
            if (result != null) {
                cursor.set(result.nextCursor());
                lastExpiredCount.set(result.expiredWaits());
            }
            lastCompletedAt.set(clock.now());
            activeSubscription.set(null);
            running.set(false);
            if (result != null && result.expiredWaits() > 0) {
                LOG.info("Expired {} node wait deadline(s) across {} run page(s)",
                        result.expiredWaits(), result.pagesScanned());
            }
        }
    }

    private void recordFailure(String reason, Throwable error) {
        synchronized (lifecycleLock) {
            if (stopping.get()) {
                activeSubscription.set(null);
                running.set(false);
                return;
            }
            lastCompletedAt.set(clock.now());
            lastError.set(error != null && error.getMessage() != null
                    ? error.getMessage()
                    : error != null ? error.getClass().getName() : "unknown");
            activeSubscription.set(null);
            running.set(false);
            LOG.warn("Node wait deadline {} sweep failed: {}", reason, lastError.get());
            LOG.debug("Node wait deadline sweep failure details", error);
        }
    }

    void onShutdown(@Observes ShutdownEvent ignored) {
        stop();
    }

    @PreDestroy
    void stop() {
        synchronized (lifecycleLock) {
            stopping.set(true);
            Cancellable subscription = activeSubscription.getAndSet(null);
            if (subscription != null) {
                subscription.cancel();
            }
            running.set(false);
        }
    }

    public record SchedulerStatus(
            boolean enabled,
            boolean running,
            GlobalDueNodeWaitCursor cursor,
            Instant lastStartedAt,
            Instant lastCompletedAt,
            int lastExpiredCount,
            String lastError) {
    }
}
