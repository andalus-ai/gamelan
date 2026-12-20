package tech.kayys.gamelan.runtime.executor.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.core.Vertx;
import io.vertx.mutiny.pgclient.PgConnectOptions;
import io.vertx.mutiny.pgclient.PgPool;
import io.vertx.mutiny.sqlclient.PoolOptions;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnership;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorWorkloadIdentity;
import tech.kayys.gamelan.engine.executor.ownership.OwnershipClaimResult;

@QuarkusTest
@QuarkusTestResource(PostgresExecutorOwnershipTestResource.class)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresExecutorOwnershipRepositoryTest {

    private static final String EXECUTOR_ID = "executor-postgres-1";
    private static final ExecutorWorkloadIdentity OWNER = owner("workload-a");
    private static final ExecutorWorkloadIdentity OTHER_OWNER = owner("workload-b");

    @Inject
    PostgresExecutorOwnershipRepository repository;

    @Inject
    Pool pgPool;

    @BeforeEach
    void resetDatabase() {
        pgPool.query("TRUNCATE TABLE executor_ownership_events, executor_ownerships RESTART IDENTITY")
                .execute().await().indefinitely();
    }

    @Test
    void concurrentFirstClaimsHaveExactlyOneWinnerAndOneIdempotentReplay() {
        var requested = ownership(EXECUTOR_ID, OWNER);
        var pair = Uni.combine().all()
                .unis(repository.claim(requested), repository.claim(requested))
                .asTuple()
                .await().indefinitely();

        List<OwnershipClaimResult.Status> statuses = List.of(
                pair.getItem1().status(), pair.getItem2().status());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == OwnershipClaimResult.Status.CLAIMED).count());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == OwnershipClaimResult.Status.ALREADY_OWNED).count());
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownerships"));
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void concurrentDifferentWorkloadsCannotBothClaimTheSameExecutorId() {
        var pair = Uni.combine().all()
                .unis(repository.claim(ownership(EXECUTOR_ID, OWNER)),
                        repository.claim(ownership(EXECUTOR_ID, OTHER_OWNER)))
                .asTuple()
                .await().indefinitely();

        List<OwnershipClaimResult.Status> statuses = List.of(
                pair.getItem1().status(), pair.getItem2().status());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == OwnershipClaimResult.Status.CLAIMED).count());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == OwnershipClaimResult.Status.OWNED_BY_ANOTHER).count());
        assertTrue(Set.of("workload-a", "workload-b")
                .contains(scalarText("SELECT workload_id FROM executor_ownerships")));
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownerships"));
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void anotherWorkloadCannotTakeOverAnExistingExecutorId() {
        repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();

        var conflict = repository.claim(ownership(EXECUTOR_ID, OTHER_OWNER)).await().indefinitely();

        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER, conflict.status());
        assertTrue(conflict.ownership().isEmpty());
        assertEquals("workload-a", scalarText("SELECT workload_id FROM executor_ownerships"));
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void revokedExecutorIdRemainsReservedAcrossSubsequentLookups() {
        repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();
        assertTrue(repository.revoke(EXECUTOR_ID, OWNER, Instant.now()).await().indefinitely());

        var revoked = repository.findByExecutorId(EXECUTOR_ID).await().indefinitely().orElseThrow();
        var replay = repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();
        var takeover = repository.claim(ownership(EXECUTOR_ID, OTHER_OWNER)).await().indefinitely();

        assertEquals(ExecutorOwnership.Status.REVOKED, revoked.status());
        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER, replay.status());
        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER, takeover.status());
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownerships"));
        assertEquals(2L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void auditInsertFailureRollsBackTheOwnershipClaim() {
        pgPool.query("""
                ALTER TABLE executor_ownership_events
                ADD CONSTRAINT ck_test_reject_claim
                CHECK (executor_id <> 'executor-postgres-1')
                """).execute().await().indefinitely();
        try {
            org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                    () -> repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely());
        } finally {
            pgPool.query("ALTER TABLE executor_ownership_events DROP CONSTRAINT ck_test_reject_claim")
                    .execute().await().indefinitely();
        }

        assertEquals(0L, count("SELECT COUNT(*) FROM executor_ownerships"));
        assertEquals(0L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void revokeRequiresExactOwnerAndIsSingleTransition() {
        repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();

        assertFalse(repository.revoke(EXECUTOR_ID, OTHER_OWNER, Instant.now()).await().indefinitely());
        assertTrue(repository.revoke(EXECUTOR_ID, OWNER, Instant.now()).await().indefinitely());
        assertFalse(repository.revoke(EXECUTOR_ID, OWNER, Instant.now()).await().indefinitely());

        var binding = repository.findByExecutorId(EXECUTOR_ID).await().indefinitely().orElseThrow();
        assertEquals(ExecutorOwnership.Status.REVOKED, binding.status());
        assertEquals(1L, binding.version());
        assertEquals(2L, count("SELECT COUNT(*) FROM executor_ownership_events"));
    }

    @Test
    void concurrentRevocationProducesOneAuditTransition() {
        repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();

        var pair = Uni.combine().all()
                .unis(repository.revoke(EXECUTOR_ID, OWNER, Instant.now()),
                        repository.revoke(EXECUTOR_ID, OWNER, Instant.now()))
                .asTuple()
                .await().indefinitely();

        assertEquals(1L, List.of(pair.getItem1(), pair.getItem2()).stream().filter(Boolean::booleanValue).count());
        assertEquals(1L, count("SELECT COUNT(*) FROM executor_ownership_events WHERE event_type = 'REVOKED'"));
        assertEquals(ExecutorOwnership.Status.REVOKED,
                repository.findByExecutorId(EXECUTOR_ID).await().indefinitely().orElseThrow().status());
    }

    @Test
    void claimIsIdempotentOnlyForSameExecutorTypeAndSameOwner() {
        repository.claim(ownership(EXECUTOR_ID, OWNER)).await().indefinitely();

        var sameOwnerDifferentType = repository.claim(
                ExecutorOwnership.active(EXECUTOR_ID, "http", OWNER, Instant.now()))
                .await().indefinitely();

        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER, sameOwnerDifferentType.status());
        assertFalse(sameOwnerDifferentType.ownership().isPresent());
    }

    private static ExecutorWorkloadIdentity owner(String workloadId) {
        return new ExecutorWorkloadIdentity(
                "https://issuer.example", "release-subject", "tenant-a",
                "release-a", workloadId, Set.of("email", "http"), true);
    }

    private static ExecutorOwnership ownership(String executorId, ExecutorWorkloadIdentity owner) {
        return ExecutorOwnership.active(executorId, "email", owner, Instant.now());
    }

    private long count(String sql) {
        return pgPool.query(sql).execute().await().indefinitely().iterator().next().getLong(0);
    }

    private String scalarText(String sql) {
        return pgPool.query(sql).execute().await().indefinitely().iterator().next().getString(0);
    }
}
