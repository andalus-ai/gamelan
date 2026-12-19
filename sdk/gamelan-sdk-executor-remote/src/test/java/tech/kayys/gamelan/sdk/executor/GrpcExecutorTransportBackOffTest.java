package tech.kayys.gamelan.sdk.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.smallrye.mutiny.Uni;

class GrpcExecutorTransportBackOffTest {

    @Test
    void theBoundIsNeverBelowTheInitialDelay() {
        assertEquals(Duration.ofSeconds(30), GrpcExecutorTransport.maxRetryBackOff(Duration.ofSeconds(5)));
        assertEquals(Duration.ofSeconds(30), GrpcExecutorTransport.maxRetryBackOff(Duration.ZERO));
        assertEquals(Duration.ofMinutes(2), GrpcExecutorTransport.maxRetryBackOff(Duration.ofMinutes(2)));
        for (Duration initial : new Duration[] {Duration.ofMillis(1), Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(5)}) {
            assertTrue(GrpcExecutorTransport.maxRetryBackOff(initial).compareTo(initial) >= 0);
        }
    }

    @Test
    void aFailingCallIsRetriedAndThenFailsWithItsOwnErrorNotWithMutinysJitterError() {
        // the shape of the registration call, with the delays scaled down: initial delay above the old fixed 1 s bound would take too long to wait out
        Duration initial = Duration.ofMillis(20);
        AtomicInteger attempts = new AtomicInteger();
        Uni<String> call = Uni.createFrom().<String>item(() -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("server unreachable");
        }).onFailure().retry().withBackOff(initial, GrpcExecutorTransport.maxRetryBackOff(initial)).atMost(2);
        RuntimeException e = assertThrows(RuntimeException.class, () -> call.await().atMost(Duration.ofSeconds(10)));
        assertTrue(String.valueOf(e.getMessage()).contains("server unreachable") || String.valueOf(e.getCause()).contains("server unreachable"),
                "the caller must see the real failure, got: " + e);
        assertEquals(3, attempts.get());
    }
}
