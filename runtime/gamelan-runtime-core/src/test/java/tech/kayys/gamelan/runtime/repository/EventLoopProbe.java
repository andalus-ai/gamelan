package tech.kayys.gamelan.runtime.repository;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;

/** Subscribes from a thread that Mutiny is told must not block, like a Vert.x event loop, and reports where the work ran. */
final class EventLoopProbe {
    static final String LOOP = "fake-event-loop";

    private EventLoopProbe() {
    }

    /** The name of the thread the Uni's item was produced on; fails when the Uni failed (e.g. "The current thread cannot be blocked"). */
    static String run(Supplier<Uni<String>> call) throws Exception {
        Infrastructure.setCanCallerThreadBeBlockedSupplier(() -> !Thread.currentThread().getName().startsWith(LOOP));
        try {
            AtomicReference<String> item = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch done = new CountDownLatch(1);
            Thread loop = new Thread(() -> call.get().subscribe().with(v -> {
                item.set(v);
                done.countDown();
            }, f -> {
                failure.set(f);
                done.countDown();
            }), LOOP);
            loop.start();
            if (!done.await(20, TimeUnit.SECONDS)) {
                throw new AssertionError("no result within 20 s");
            }
            if (failure.get() != null) {
                throw new AssertionError("failed on the event loop: " + failure.get(), failure.get());
            }
            return item.get();
        } finally {
            Infrastructure.setCanCallerThreadBeBlockedSupplier(() -> true);
        }
    }
}
