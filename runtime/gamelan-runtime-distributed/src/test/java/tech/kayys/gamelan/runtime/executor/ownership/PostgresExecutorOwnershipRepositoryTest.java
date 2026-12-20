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

/**
 * Exercises the durable ownership contract against PostgreSQL itself.
 *
 * <p>These tests deliberately bypass Quarkus boot so they verify the repository's
 * SQL and transaction semantics without starting unrelated distributed services.</p>
 */
@Testcontainers
class PostgresExecutorOwnershipRepositoryTest {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine");

    private static final ExecutorWorkloadIdentity OWNER = new ExecutorWorkloadIdentity(
            "https://issuer.example", "subject-a", "tenant-a", "release-a",
            "workload-a", Set.of("email"), true);

    private static final ExecutorWorkloadIdentity OTHER_OWNER = new ExecutorWorkloadIdentity(
            "https://issuer.example", "subject-b", "tenant-a", "release-a",
            "workload-b", Set.of("email"), true);

    private static Vertx vertx;
    private static PgPool pool;

    private final PostgresExecutorOwnershipRepository repository =
            new PostgresExecutorOwnershipRepository();

    @org.junit.jupiter.api.BeforeAll
    static void openPool() {
        vertx = Vertx.vertx();
        pool = PgPool.pool(vertx, new PgConnectOptions()
                .setHost(POSTGRES.getHost())
                .setPort(POSTGRES.getMappedPort(5432))
                .setDatabase(POSTGRES.getDatabaseName())
                .setUser(POSTGRES.getUsername())
                .setPassword(POSTGRES.getPassword()), new PoolOptions().setMaxSize(8));
    }

    @AfterAll
    static void closePool() {
        if (pool != null) {
            pool.closeAndAwait();
        }
        if (vertx != null) {
            vertx.closeAndAwait();
        }
    }

    @BeforeEach
    void prepareSchema() {
        execute("""
                CREATE TABLE IF NOT EXISTS executor_ownerships (
                    executor_id VARCHAR(255) PRIMARY KEY,
                    issuer VARCHAR(512) NOT NULL,
                    subject VARCHAR(512) NOT NULL,
                    tenant_id VARCHAR(128) NOT NULL,
                    release_id VARCHAR(255) NOT NULL,
                    workload_id VARCHAR(255) NOT NULL,
                    executor_type VARCHAR(255) NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
                    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
                    version BIGINT NOT NULL DEFAULT 0,
                    CONSTRAINT ck_executor_ownership_status CHECK (status IN ('ACTIVE', 'REVOKED')),
                    CONSTRAINT ck_executor_ownership_version CHECK (version >= 0)
                )
                """);
        execute("""
                CREATE TABLE IF NOT EXISTS executor_ownership_events (
                    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    executor_id VARCHAR(255) NOT NULL,
                    event_type VARCHAR(16) NOT NULL,
                    issuer VARCHAR(512) NOT NULL,
                    subject VARCHAR(512) NOT NULL,
                    tenant_id VARCHAR(128) NOT NULL,
                    release_id VARCHAR(255) NOT NULL,
                    workload_id VARCHAR(255) NOT NULL,
                    executor_type VARCHAR(255) NOT NULL,
                    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
                )
                """);
        execute("DROP TRIGGER IF EXISTS reject_ownership_event_insert ON executor_ownership_events");
        execute("DROP FUNCTION IF EXISTS reject_ownership_event_insert()");
        execute("TRUNCATE TABLE executor_ownership_events, executor_ownerships RESTART IDENTITY");
        repository.pgPool = pool;
    }

    @Test
    void claimIsIdempotentForSameStableOwnerAndType() {
        var first = repository.claim(ownership("executor-idempotent"))
                .await().atMost(Duration.ofSeconds(5));
        var second = repository.claim(ownership("executor-idempotent"))
                .await().atMost(Duration.ofSeconds(5));

        assertEquals(OwnershipClaimResult.Status.CLAIMED, first.status());
        assertEquals(OwnershipClaimResult.Status.ALREADY_OWNED, second.status());
        assertEquals(1L, count("executor_ownership_events"));
    }

    @Test
    void concurrentClaimsHaveExactlyOneOwner() {
        var results = Uni.combine().all().unis(
                repository.claim(ownership("executor-race")),
                repository.claim(ExecutorOwnership.active(
                        "executor-race", "email", OTHER_OWNER, Instant.now())))
                .asTuple()
                .await().atMost(Duration.ofSeconds(10));

        Set<OwnershipClaimResult.Status> statuses =
                Set.of(results.getItem1().status(), results.getItem2().status());

        assertEquals(Set.of(
                OwnershipClaimResult.Status.CLAIMED,
                OwnershipClaimResult.Status.OWNED_BY_ANOTHER), statuses);
        assertEquals(1L, count("executor_ownerships"));
        assertEquals(1L, count("executor_ownership_events"));
    }

    @Test
    void revocationRequiresCompleteStableOwnerAndNeverReleasesId() {
        repository.claim(ownership("executor-revoked")).await().indefinitely();

        assertFalse(repository.revoke("executor-revoked", OTHER_OWNER, Instant.now())
                .await().indefinitely());
        assertTrue(repository.revoke("executor-revoked", OWNER, Instant.now())
                .await().indefinitely());

        var stored = repository.findByExecutorId("executor-revoked")
                .await().indefinitely().orElseThrow();
        assertEquals(ExecutorOwnership.Status.REVOKED, stored.status());
        assertEquals(1L, stored.version());

        var reclaim = repository.claim(ExecutorOwnership.active(
                "executor-revoked", "email", OTHER_OWNER, Instant.now()))
                .await().indefinitely();
        assertEquals(OwnershipClaimResult.Status.OWNED_BY_ANOTHER, reclaim.status());
        assertEquals(2L, count("executor_ownership_events"));
    }

    @Test
    void auditInsertFailureRollsBackOwnershipClaim() {
        execute("""
                CREATE FUNCTION reject_ownership_event_insert() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'injected audit write failure';
                END;
                $$
                """);
        execute("""
                CREATE TRIGGER reject_ownership_event_insert
                BEFORE INSERT ON executor_ownership_events
                FOR EACH ROW EXECUTE FUNCTION reject_ownership_event_insert()
                """);

        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> repository.claim(ownership("executor-rollback"))
                        .await().atMost(Duration.ofSeconds(5)));

        assertTrue(repository.findByExecutorId("executor-rollback")
                .await().indefinitely().isEmpty());
        assertEquals(0L, count("executor_ownership_events"));
    }

    private static ExecutorOwnership ownership(String executorId) {
        return ExecutorOwnership.active(executorId, "email", OWNER, Instant.now());
    }

    private static void execute(String sql) {
        pool.query(sql).execute().await().indefinitely();
    }

    private static long count(String table) {
        return pool.query("SELECT COUNT(*) AS total FROM " + table)
                .execute().await().indefinitely()
                .iterator().next().getLong("total");
    }
}
