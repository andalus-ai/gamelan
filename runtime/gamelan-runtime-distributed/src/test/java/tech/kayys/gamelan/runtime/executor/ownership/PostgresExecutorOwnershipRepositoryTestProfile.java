package tech.kayys.gamelan.runtime.executor.ownership;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

/**
 * Isolates the ownership repository integration test from unrelated runtime
 * migrations and supplies stable identities for required background lease owners.
 *
 * <p>The test resource creates the two ownership tables directly, so Flyway and
 * datasource Dev Services are deliberately disabled for this test profile.</p>
 */
public class PostgresExecutorOwnershipRepositoryTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.db-kind", "postgresql",
                "quarkus.flyway.enabled", "false",
                "quarkus.datasource.devservices.enabled", "false",
                // This test exercises only the PostgreSQL ownership repository. Keep
                // unrelated workflow persistence, recovery, and outbox workers local.
                "gamelan.workflow.persistence.store", "file",
                "gamelan.recovery.enabled", "false",
                "gamelan.event.publisher.family", "local",
                "gamelan.executor-ownership.store", "postgres",
                "gamelan.engine.id", "gamelan-ownership-test-engine",
                "gamelan.recovery.distributed-lease.owner-id", "gamelan-ownership-test-recovery",
                "gamelan.workflow.wakeup.dead-letter-audit.retention.lease.owner-id",
                "gamelan-ownership-test-dead-letter-audit",
                "gamelan.workflow.wakeup.outbox-owner-id", "gamelan-ownership-test-outbox");
    }
}
