package tech.kayys.gamelan.runtime.executor.ownership;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

import org.testcontainers.postgresql.PostgreSQLContainer;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/** Isolated PostgreSQL schema for the executor ownership repository integration tests. */
public class PostgresExecutorOwnershipTestResource implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer postgres;

    @Override
    public Map<String, String> start() {
        postgres = new PostgreSQLContainer("postgres:16-alpine")
                .withDatabaseName("gamelan_ownership_test")
                .withUsername("gamelan")
                .withPassword("gamelan");
        postgres.start();
        createSchema();
        return Map.of(
                "quarkus.datasource.db-kind", "postgresql",
                "quarkus.datasource.username", postgres.getUsername(),
                "quarkus.datasource.password", postgres.getPassword(),
                "quarkus.datasource.reactive.url", "postgresql://" + postgres.getHost() + ":"
                        + postgres.getMappedPort(5432) + "/" + postgres.getDatabaseName(),
                "quarkus.datasource.jdbc.url", postgres.getJdbcUrl(),
                "quarkus.datasource.devservices.enabled", "false",
                "quarkus.datasource.reactive.max-size", "8",
                "quarkus.flyway.enabled", "false",
                "gamelan.engine.id", "gamelan-ownership-test-engine",
                "gamelan.recovery.distributed-lease.owner-id", "gamelan-ownership-test-recovery",
                "gamelan.workflow.wakeup.outbox-owner-id", "gamelan-ownership-test-outbox",
                "gamelan.workflow.wakeup.dead-letter-audit.retention.lease.owner-id",
                "gamelan-ownership-test-dead-letter-audit",
                "gamelan.executor-ownership.store", "postgres",
                "gamelan.executor-ownership.mode", "strict");
    }

    private void createSchema() {
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE executor_ownerships (
                        executor_id VARCHAR(255) PRIMARY KEY,
                        issuer VARCHAR(512) NOT NULL,
                        subject VARCHAR(512) NOT NULL,
                        tenant_id VARCHAR(128) NOT NULL,
                        release_id VARCHAR(255) NOT NULL,
                        workload_id VARCHAR(255) NOT NULL,
                        executor_type VARCHAR(255) NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL,
                        status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
                        version BIGINT NOT NULL DEFAULT 0,
                        CONSTRAINT ck_executor_ownership_status CHECK (status IN ('ACTIVE', 'REVOKED')),
                        CONSTRAINT ck_executor_ownership_version CHECK (version >= 0),
                        CONSTRAINT ck_executor_ownership_executor_id CHECK (length(btrim(executor_id)) > 0)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE executor_ownership_events (
                        event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        executor_id VARCHAR(255) NOT NULL,
                        event_type VARCHAR(16) NOT NULL,
                        issuer VARCHAR(512) NOT NULL,
                        subject VARCHAR(512) NOT NULL,
                        tenant_id VARCHAR(128) NOT NULL,
                        release_id VARCHAR(255) NOT NULL,
                        workload_id VARCHAR(255) NOT NULL,
                        executor_type VARCHAR(255) NOT NULL,
                        occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        CONSTRAINT ck_executor_ownership_event_type CHECK (event_type IN ('CLAIMED', 'REVOKED'))
                    )
                    """);
        } catch (Exception error) {
            throw new IllegalStateException("Unable to initialize PostgreSQL executor ownership schema", error);
        }
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
