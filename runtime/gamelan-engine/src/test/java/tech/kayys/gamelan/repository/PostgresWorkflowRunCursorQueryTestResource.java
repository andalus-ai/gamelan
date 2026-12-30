package tech.kayys.gamelan.repository;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

import org.testcontainers.containers.PostgreSQLContainer;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/** Starts an isolated PostgreSQL database for workflow-run cursor query tests. */
public class PostgresWorkflowRunCursorQueryTestResource implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer<?> postgres;

    @Override
    public Map<String, String> start() {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("gamelan_cursor_test")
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
                // PostgresWorkflowRunRepository is an @Alternative; the property condition
                // activates the bean, but Arc still requires the alternative to be selected.
                "quarkus.arc.selected-alternatives", PostgresWorkflowRunRepository.class.getName());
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
                        definition_version VARCHAR(32),
                        status VARCHAR(32) NOT NULL,
                        context_variables JSONB,
                        node_executions JSONB,
                        execution_path JSONB,
                        suspension_info JSONB,
                        pending_signals JSONB,
                        compensation_state JSONB,
                        metadata JSONB,
                        created_at TIMESTAMPTZ NOT NULL,
                        started_at TIMESTAMPTZ,
                        completed_at TIMESTAMPTZ,
                        last_updated_at TIMESTAMPTZ NOT NULL,
                        version BIGINT NOT NULL DEFAULT 0,
                        event_sequence BIGINT NOT NULL DEFAULT 0
                    )
                    """);
            statement.execute("""
                    CREATE INDEX idx_cursor_tenant_definition_status_created
                    ON workflow_runs (tenant_id, definition_id, status, created_at DESC, run_id DESC)
                    """);
        } catch (Exception error) {
            throw new IllegalStateException("Unable to initialize PostgreSQL workflow-run cursor test schema", error);
        }
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
