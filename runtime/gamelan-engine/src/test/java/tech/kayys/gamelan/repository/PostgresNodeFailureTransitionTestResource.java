package tech.kayys.gamelan.repository;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

import org.testcontainers.containers.PostgreSQLContainer;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/**
 * Provides an isolated PostgreSQL schema for node-failure transaction tests.
 * The DDL intentionally mirrors the columns and constraints used by the production
 * V1, V10, and V13 migrations, while remaining scoped to this test database.
 */
public class PostgresNodeFailureTransitionTestResource implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer<?> postgres;

    @Override
    public Map<String, String> start() {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("gamelan_failure_test")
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
                "quarkus.datasource.reactive.max-size", "4",
                "gamelan.workflow.persistence.store", "postgres",
                "gamelan.workflow.wakeup.outbox.store", "postgres");
    }

    private void createSchema() {
        try (Connection connection = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE workflow_runs (
                        run_id VARCHAR(64) PRIMARY KEY,
                        tenant_id VARCHAR(64) NOT NULL,
                        definition_id VARCHAR(128) NOT NULL,
                        status VARCHAR(32) NOT NULL,
                        context_variables JSONB,
                        node_executions JSONB,
                        execution_path JSONB,
                        suspension_info JSONB,
                        pending_signals JSONB,
                        compensation_state JSONB,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        started_at TIMESTAMPTZ,
                        completed_at TIMESTAMPTZ,
                        last_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        version BIGINT NOT NULL DEFAULT 0
                    )
                    """);
            statement.execute("""
                    CREATE FUNCTION test_touch_workflow_run() RETURNS trigger AS $$
                    BEGIN
                        NEW.version := OLD.version + 1;
                        NEW.last_updated_at := NOW();
                        RETURN NEW;
                    END;
                    $$ LANGUAGE plpgsql
                    """);
            statement.execute("""
                    CREATE TRIGGER test_workflow_run_version
                    BEFORE UPDATE ON workflow_runs
                    FOR EACH ROW EXECUTE FUNCTION test_touch_workflow_run()
                    """);
            statement.execute("""
                    CREATE TABLE workflow_events (
                        event_id VARCHAR(64) PRIMARY KEY,
                        run_id VARCHAR(64) NOT NULL,
                        tenant_id VARCHAR(64) NOT NULL,
                        event_type VARCHAR(64) NOT NULL,
                        sequence_number BIGINT NOT NULL,
                        event_data JSONB NOT NULL,
                        occurred_at TIMESTAMPTZ NOT NULL,
                        metadata JSONB,
                        CONSTRAINT uk_event_tenant_run_sequence
                            UNIQUE (tenant_id, run_id, sequence_number)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE workflow_run_wakeup_outbox (
                        wakeup_key VARCHAR(256) PRIMARY KEY,
                        intent_id VARCHAR(64) NOT NULL UNIQUE,
                        run_id VARCHAR(64) NOT NULL,
                        tenant_id VARCHAR(128),
                        reason VARCHAR(128) NOT NULL,
                        event_payload JSONB NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        last_attempt_at TIMESTAMPTZ,
                        last_error TEXT,
                        lease_owner VARCHAR(128),
                        lease_expires_at TIMESTAMPTZ,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        CONSTRAINT ck_workflow_wakeup_attempts_nonnegative CHECK (attempts >= 0)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE workflow_node_failure_operations (
                        tenant_id VARCHAR(64) NOT NULL,
                        run_id VARCHAR(64) NOT NULL,
                        idempotency_key VARCHAR(256) NOT NULL,
                        node_id VARCHAR(128) NOT NULL,
                        attempt INTEGER NOT NULL,
                        request_fingerprint CHAR(64) NOT NULL,
                        outcome_status VARCHAR(16) NOT NULL,
                        outcome JSONB NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        CONSTRAINT pk_workflow_node_failure_operations
                            PRIMARY KEY (tenant_id, run_id, idempotency_key),
                        CONSTRAINT ck_workflow_node_failure_operation_key_nonblank
                            CHECK (length(btrim(idempotency_key)) > 0),
                        CONSTRAINT ck_workflow_node_failure_operation_attempt_nonnegative
                            CHECK (attempt >= 0),
                        CONSTRAINT ck_workflow_node_failure_operation_fingerprint_sha256
                            CHECK (request_fingerprint ~ '^[0-9a-f]{64}
                    )
                    """);
        } catch (Exception error) {
            throw new IllegalStateException("Unable to initialize PostgreSQL node-failure test schema", error);
        }
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
),
                        CONSTRAINT ck_workflow_node_failure_operation_outcome_status
                            CHECK (outcome_status IN ('APPLIED', 'STALE')),
                        CONSTRAINT ck_workflow_node_failure_operation_outcome_object
                            CHECK (jsonb_typeof(outcome) = 'object')
                    )
                    """);
        } catch (Exception error) {
            throw new IllegalStateException("Unable to initialize PostgreSQL node-failure test schema", error);
        }
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
