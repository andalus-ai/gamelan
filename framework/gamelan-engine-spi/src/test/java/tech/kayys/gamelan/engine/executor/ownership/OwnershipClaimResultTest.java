package tech.kayys.gamelan.engine.executor.ownership;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.Set;

import org.junit.jupiter.api.Test;

class OwnershipClaimResultTest {

    @Test
    void exposesDistinctClaimOutcomes() {
        var owner = new ExecutorWorkloadIdentity(
                "issuer", "subject", "tenant", "release", "workload", Set.of("http"), true);
        var ownership = ExecutorOwnership.active(
                "executor-1", "http", owner, Instant.parse("2026-12-19T00:00:00Z"));

        assertEquals(OwnershipClaimResult.Status.CLAIMED,
                OwnershipClaimResult.claimed(ownership).status());
        assertEquals(OwnershipClaimResult.Status.ALREADY_OWNED,
                OwnershipClaimResult.alreadyOwned(ownership).status());
        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER,
                OwnershipClaimResult.ownedByAnother().status());
        assertTrue(OwnershipClaimResult.ownedByAnother().ownership().isEmpty());
    }

    @Test
    void doesNotExposeConflictingOwnerDetails() {
        var owner = new ExecutorWorkloadIdentity(
                "issuer", "subject", "tenant", "release", "workload", Set.of("http"), true);
        var ownership = ExecutorOwnership.active(
                "executor-1", "http", owner, Instant.parse("2026-12-19T00:00:00Z"));

        assertThrows(IllegalArgumentException.class, () ->
                new OwnershipClaimResult(
                        OwnershipClaimResult.Status.OWNED_BY_ANOTHER,
                        java.util.Optional.of(ownership)));
    }

    @Test
    void requiresOwnershipForSuccessfulOutcomes() {
        assertThrows(IllegalArgumentException.class,
                () -> new OwnershipClaimResult(OwnershipClaimResult.Status.CLAIMED, null));
        assertThrows(IllegalArgumentException.class,
                () -> new OwnershipClaimResult(OwnershipClaimResult.Status.ALREADY_OWNED, null));
    }
}
