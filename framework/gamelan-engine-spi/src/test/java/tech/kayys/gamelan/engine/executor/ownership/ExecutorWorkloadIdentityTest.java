package tech.kayys.gamelan.engine.executor.ownership;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Set;

import org.junit.jupiter.api.Test;

class ExecutorWorkloadIdentityTest {

    @Test
    void normalizesAllowedTypesAndChecksStableOwnerIdentity() {
        var first = identity(Set.of(" HTTP ", "Database"), true);
        var rotated = identity(Set.of("http"), false);

        assertTrue(first.allowsExecutorType("HTTP"));
        assertTrue(first.allowsExecutorType(" database "));
        assertFalse(first.allowsExecutorType("agent"));
        assertTrue(first.sameOwner(rotated));
        assertEquals(Set.of("http", "database"), first.allowedExecutorTypes());
        assertThrows(UnsupportedOperationException.class,
                () -> first.allowedExecutorTypes().add("agent"));
    }

    @Test
    void rejectsMissingOwnerClaimsAndEmptyAllowList() {
        assertThrows(IllegalArgumentException.class,
                () -> new ExecutorWorkloadIdentity("", "sub", "tenant", "release",
                        "workload", Set.of("http"), true));
        assertThrows(IllegalArgumentException.class,
                () -> identity(Set.of(), true));
    }

    private static ExecutorWorkloadIdentity identity(Set<String> types, boolean registrationAllowed) {
        return new ExecutorWorkloadIdentity(
                "https://issuer.example", "service:wayang", "tenant-1",
                "release-1", "workload-1", types, registrationAllowed);
    }
}
