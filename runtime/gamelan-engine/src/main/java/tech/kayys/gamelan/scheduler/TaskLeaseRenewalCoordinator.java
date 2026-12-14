package tech.kayys.gamelan.scheduler;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.Cancellable;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import tech.kayys.gamelan.engine.executor.ExecutorInfo;
import tech.kayys.gamelan.engine.queue.TaskQueuePort;

/**
 * Owns the dispatch/lease-renewal lifecycle for one queue delivery.
 *
 * <p>Keeping this state machine separate from TaskWorker makes lease ownership,
 * renewal failures and dispatch cancellation independently testable.</p>
 */
@ApplicationScoped
public class TaskLeaseRenewalCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(TaskLeaseRenewalCoordinator.class);
    private static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(10);
    private static final Duration DEFAULT_DURATION = Duration.ofSeconds(30);
    private static final Duration DEFAULT_DISPATCH_TIMEOUT = Duration.ofMinutes(5);

    @ConfigProperty(name = "gamelan.task-worker.lease-renewal.enabled", defaultValue = "true")
    boolean leaseRenewalEnabled = true;

    @ConfigProperty(name = "gamelan.task-worker.lease-renewal.interval", defaultValue = "10s")
    Duration leaseRenewalInterval = DEFAULT_INTERVAL;

    @ConfigProperty(name = "gamelan.task-worker.lease-renewal.duration", defaultValue = "30s")
    Duration leaseRenewalDuration = DEFAULT_DURATION;

    @ConfigProperty(name = "gamelan.task-worker.dispatch-timeout", defaultValue = "5m")
    Duration dispatchTimeout = DEFAULT_DISPATCH_TIMEOUT;

    private volatile ScheduledExecutorService scheduler;

    public Uni<Void> dispatch(
            TaskQueuePort queue,
            TaskQueuePort.QueuedTask delivery,
            ExecutorInfo executor,
            Supplier<Uni<Void>> dispatchSupplier) {
        Objects.requireNonNull(queue, "queue cannot be null");
        Objects.requireNonNull(delivery, "delivery cannot be null");
        Objects.requireNonNull(dispatchSupplier, "dispatchSupplier cannot be null");

        final Uni<Void> dispatch;
        try {
            dispatch = dispatchSupplier.get();
            if (dispatch == null) {
                return Uni.createFrom().failure(new IllegalStateException(
                        "Task dispatcher returned null dispatch result"));
            }
        } catch (RuntimeException error) {
            return Uni.createFrom().failure(error);
        }

        return Uni.createFrom().emitter(emitter -> {
            LeaseRenewal renewal = new LeaseRenewal();
            renewal.setLeaseLostHandler(emitter::fail);
            emitter.onTermination(renewal::stop);

            if (leaseRenewalEnabled && delivery.hasLeaseExpiry()) {
                startRenewal(queue, delivery, effectiveRenewalDuration(), renewal);
            }
            if (renewal.isStopped()) {
                return;
            }

            Cancellable dispatchSubscription = withTimeout(dispatch, delivery, executor)
                    .subscribe().with(
                            ignored -> {
                                renewal.stop();
                                emitter.complete(null);
                            },
                            error -> {
                                renewal.stop();
                                emitter.fail(error);
                            });
            renewal.setDispatchSubscription(dispatchSubscription);
        });
    }

    /** Whether lease renewal is switched on (status output of {@code TaskWorker}). */
    public boolean isEnabled() {
        return leaseRenewalEnabled;
    }

    /** The dispatch timeout in effect: the configured one, or the default when it is unset, zero or negative. */
    public Duration dispatchTimeoutValue() {
        return positiveDuration(dispatchTimeout, DEFAULT_DISPATCH_TIMEOUT);
    }

    /** The renewal interval in effect: the configured one, or the default when it is unset, zero or negative. */
    public Duration renewalInterval() {
        return positiveDuration(leaseRenewalInterval, DEFAULT_INTERVAL);
    }

    /** The renewal duration in effect: the configured one, or the default when it is unset, zero or negative. */
    public Duration renewalDuration() {
        return effectiveRenewalDuration();
    }

    public boolean isSchedulerRunning() {
        ScheduledExecutorService current = scheduler;
        return current != null && !current.isShutdown();
    }

    @PreDestroy
    void shutdown() {
        ScheduledExecutorService current = scheduler;
        if (current != null) {
            current.shutdownNow();
            scheduler = null;
        }
    }

    private Uni<Void> withTimeout(
            Uni<Void> dispatch,
            TaskQueuePort.QueuedTask delivery,
            ExecutorInfo executor) {
        Duration timeout = dispatchTimeout != null
                && !dispatchTimeout.isZero()
                && !dispatchTimeout.isNegative()
                        ? dispatchTimeout
                        : null;
        if (timeout == null) {
            return dispatch;
        }
        return dispatch.ifNoItem().after(timeout).failWith(() -> new TaskDispatchTimeoutException(
                "Task dispatch timed out after " + timeout
                        + " for message " + delivery.messageId()
                        + " executor=" + (executor != null ? executor.executorId() : "<null>")));
    }

    private void startRenewal(
            TaskQueuePort queue,
            TaskQueuePort.QueuedTask delivery,
            Duration duration,
            LeaseRenewal renewal) {
        Duration interval = positiveDuration(leaseRenewalInterval, DEFAULT_INTERVAL);
        long intervalMillis = Math.max(1L, interval.toMillis());
        ScheduledFuture<?> future = scheduler().scheduleAtFixedRate(
                () -> renew(queue, delivery, duration, renewal),
                intervalMillis,
                intervalMillis,
                TimeUnit.MILLISECONDS);
        renewal.setFuture(future);
    }

    private void renew(
            TaskQueuePort queue,
            TaskQueuePort.QueuedTask delivery,
            Duration duration,
            LeaseRenewal renewal) {
        if (renewal.isStopped() || !renewal.beginRenewal()) {
            return;
        }
        final Uni<Boolean> request;
        try {
            request = queue.renewLease(delivery, duration);
            if (request == null) {
                throw new IllegalStateException("Task queue returned null lease renewal result");
            }
        } catch (RuntimeException error) {
            renewal.endRenewal();
            loseLease(delivery, renewal, error);
            return;
        }

        Cancellable active = request.subscribe().with(
                renewed -> {
                    renewal.endRenewal();
                    if (!Boolean.TRUE.equals(renewed)) {
                        loseLease(delivery, renewal, new IllegalStateException(
                                "Task queue lease renewal was rejected for message " + delivery.messageId()));
                    }
                },
                error -> {
                    renewal.endRenewal();
                    loseLease(delivery, renewal, error);
                });
        renewal.setActiveRenewal(active);
    }

    private void loseLease(TaskQueuePort.QueuedTask delivery, LeaseRenewal renewal, Throwable error) {
        if (renewal.loseLease(error)) {
            LOG.warn("Task queue lease renewal failed for message {} leaseId={}: {}; cancelling dispatch",
                    delivery.messageId(), delivery.leaseId(), errorSummary(error));
            LOG.debug("Task queue lease renewal failure", error);
        }
    }

    private ScheduledExecutorService scheduler() {
        ScheduledExecutorService current = scheduler;
        if (current == null) {
            synchronized (this) {
                current = scheduler;
                if (current == null) {
                    current = Executors.newSingleThreadScheduledExecutor(r -> {
                        Thread thread = new Thread(r, "gamelan-task-worker-lease-renewal");
                        thread.setDaemon(true);
                        return thread;
                    });
                    scheduler = current;
                }
            }
        }
        return current;
    }

    private Duration effectiveRenewalDuration() {
        return positiveDuration(leaseRenewalDuration, DEFAULT_DURATION);
    }

    private static Duration positiveDuration(Duration value, Duration fallback) {
        return value != null && !value.isZero() && !value.isNegative() ? value : fallback;
    }

    private static String errorSummary(Throwable error) {
        String message = error != null ? error.getMessage() : null;
        return message == null || message.isBlank()
                ? (error != null ? error.getClass().getSimpleName() : "unknown")
                : error.getClass().getSimpleName() + ": " + message.replaceAll("\\s+", " ").trim();
    }

    private static final class LeaseRenewal {
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final AtomicBoolean renewalInProgress = new AtomicBoolean();
        private final AtomicReference<ScheduledFuture<?>> future = new AtomicReference<>();
        private final AtomicReference<Cancellable> activeRenewal = new AtomicReference<>();
        private final AtomicReference<Cancellable> dispatchSubscription = new AtomicReference<>();
        private final AtomicReference<Consumer<Throwable>> leaseLostHandler = new AtomicReference<>();

        private boolean isStopped() { return stopped.get(); }
        private boolean beginRenewal() {
            return !stopped.get() && renewalInProgress.compareAndSet(false, true);
        }
        private void endRenewal() {
            renewalInProgress.set(false);
            activeRenewal.set(null);
        }
        private void setFuture(ScheduledFuture<?> value) {
            future.set(value);
            if (stopped.get()) value.cancel(false);
        }
        private void setActiveRenewal(Cancellable value) {
            activeRenewal.set(value);
            if (stopped.get()) value.cancel();
        }
        private void setDispatchSubscription(Cancellable value) {
            dispatchSubscription.set(value);
            if (stopped.get()) value.cancel();
        }
        private void setLeaseLostHandler(Consumer<Throwable> handler) {
            leaseLostHandler.set(handler);
        }
        private boolean loseLease(Throwable failure) {
            if (!stopped.compareAndSet(false, true)) return false;
            cancelRenewalWork();
            Cancellable dispatch = dispatchSubscription.getAndSet(null);
            if (dispatch != null) dispatch.cancel();
            Consumer<Throwable> handler = leaseLostHandler.get();
            if (handler != null) handler.accept(failure);
            return true;
        }
        private boolean stop() {
            if (!stopped.compareAndSet(false, true)) return false;
            cancelRenewalWork();
            Cancellable dispatch = dispatchSubscription.getAndSet(null);
            if (dispatch != null) dispatch.cancel();
            return true;
        }
        private void cancelRenewalWork() {
            ScheduledFuture<?> scheduled = future.getAndSet(null);
            if (scheduled != null) scheduled.cancel(false);
            Cancellable active = activeRenewal.getAndSet(null);
            if (active != null) active.cancel();
        }
    }

    private static final class TaskDispatchTimeoutException extends RuntimeException {
        private TaskDispatchTimeoutException(String message) {
            super(message);
        }
    }
}
