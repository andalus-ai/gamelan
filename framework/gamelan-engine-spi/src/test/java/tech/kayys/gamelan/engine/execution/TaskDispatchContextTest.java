package tech.kayys.gamelan.engine.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TaskDispatchContextTest {

    @Test
    void unfencedContextHasNoLeaseOwnership() {
        TaskDispatchContext context = TaskDispatchContext.unfenced();

        assertEquals("", context.leaseId());
        assertEquals(0L, context.fencingToken());
        assertFalse(context.fenced());
    }

    @Test
    void fencedContextPreservesLeaseAndMonotonicToken() {
        TaskDispatchContext context = new TaskDispatchContext(" lease-42 ", 7L);

        assertEquals("lease-42", context.leaseId());
        assertEquals(7L, context.fencingToken());
        assertTrue(context.fenced());
    }

    @Test
    void negativeFencingTokenIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskDispatchContext("lease-42", -1L));
    }
}
