package tech.kayys.gamelan.engine.executor.ownership;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.Set;

import org.junit.jupiter.api.Test;

class ExecutorOwnershipTest {

    private static final Instant NOW = Instant.parse("2026-12-19T00:00:00Z");

    @Test
    void createsAndRevokesImmutableOwnerBinding() {
        var owner = identity("workload-1");
        var ownership = ExecutorOwnership.active("executor-1", "HTTP", owner, NOW);

        assertEquals("http", ownership.executorType());
        assertTrue(ownership.isOwnedBy(owner));
        assertFalse(ownership.isOwnedBy(identity("workload-2")));

        var revoked = ownership.revoke(NOW.plusSeconds(1));
        assertEquals(ExecutorOwnership.Status.REVOKED, revoked.status());
        assertEquals(1, revoked.version());
        assertTrue(revoked.isOwnedBy(owner));
        assertEquals(revoked, revoked.revoke(NOW.plusSeconds(2)),
                "repeated revocation must not advance version or change audit time");
    }

    @Test
    void rejectsInvalidTimestampsAndVersions() {
        assertThrows(IllegalArgumentException.class, () ->
                new ExecutorOwnership("executor-1", "issuer", "subject", "tenant",
                        "release", "workload", "http", NOW, NOW.minusSeconds(1),
                        ExecutorOwnership.Status.ACTIVE, 0));
        assertThrows(IllegalArgumentException.class, () ->
                new ExecutorOwnership("executor-1", "issuer", "subject", "tenant",
                        "release", "workload", "http", NOW, NOW,
                        ExecutorOwnership.Status.ACTIVE, -1));
    }

    private static ExecutorWorkloadIdentity identity(String workloadId) {
        return new ExecutorWorkloadIdentity("issuer", "subject", "tenant",
                "release", workloadId, Set.of("http"), true);
    }
}
