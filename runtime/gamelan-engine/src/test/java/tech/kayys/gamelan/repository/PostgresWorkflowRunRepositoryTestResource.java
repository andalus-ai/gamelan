package tech.kayys.gamelan.repository;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

import org.testcontainers.containers.PostgreSQLContainer;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/**
 * Isolated PostgreSQL schema for the workflow-run repository conformance contract.
 *
 * <p>The schema covers the persistence boundary exercised by the contract: run snapshots,
 * separately persisted definitions, execution tokens, and callback registrations.</p>
 */
public class PostgresWorkflowRunRepositoryTestResource implements QuarkusTestResourceLifecycleManager {

    private PostgreSQLContainer<?> postgres;

    @Override
    public Map<String, String> start() {
        postgres = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("gamelan_run_repository_test")
                .withUsername("gamelan")
                .withPassword("gamelan");
        postgres.start();
        createSchema();
        Map<String, String> configuration = new java.util.LinkedHashMap<>();
        configuration.put("quarkus.datasource.db-kind", "postgresql");
        configuration.put("quarkus.datasource.username", postgres.getUsername());
        configuration.put("quarkus.datasource.password", postgres.getPassword());
        configuration.put("quarkus.datasource.reactive.url", "postgresql://" + postgres.getHost() + ":"
                + postgres.getMappedPort(5432) + "/" + postgres.getDatabaseName());
        configuration.put("quarkus.datasource.jdbc.url", postgres.getJdbcUrl());
        configuration.put("quarkus.datasource.devservices.enabled", "false");
        configuration.put("quarkus.datasource.reactive.max-size", "8");
        configuration.put("quarkus.hibernate-orm.schema-management.strategy", "none");
        configuration.put("quarkus.hibernate-reactive.schema-management.strategy", "none");
        configuration.put("quarkus.hibernate-orm.mapping.format.global", "ignore");
        configuration.put("quarkus.arc.selected-alternatives",
                "tech.kayys.gamelan.repository.PostgresWorkflowRunRepository");
        configuration.put("gamelan.workflow.persistence.store", "postgres");
        configuration.put("gamelan.workflow.wakeup.outbox.store", "postgres");
        configuration.put("gamelan.recovery.enabled", "false");
        configuration.put("quarkus.redis.devservices.enabled", "false");
        configuration.put("quarkus.kafka.devservices.enabled", "false");
        return Map.copyOf(configuration);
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
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        started_at TIMESTAMPTZ,
                        completed_at TIMESTAMPTZ,
                        last_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        version BIGINT NOT NULL DEFAULT 0,
                        event_sequence BIGINT NOT NULL DEFAULT 0,
                        metadata JSONB
                    )
                    """);
            statement.execute("""
                    CREATE INDEX idx_test_workflow_runs_tenant_status
                    ON workflow_runs (tenant_id, status)
                    """);
            statement.execute("""
                    CREATE INDEX idx_test_workflow_runs_tenant_run_id
                    ON workflow_runs (tenant_id, run_id)
                    """);
            statement.execute("""
                    CREATE TABLE workflow_definitions (
                        definition_id VARCHAR(128) PRIMARY KEY,
                        tenant_id VARCHAR(64) NOT NULL,
                        name VARCHAR(255) NOT NULL,
                        version VARCHAR(32) NOT NULL,
                        description TEXT,
                        definition_json JSONB NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL,
                        created_by VARCHAR(128),
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        metadata JSONB,
                        updated_at TIMESTAMPTZ,
                        updated_by VARCHAR(128),
                        CONSTRAINT uk_test_workflow_definition_tenant_name_version
                            UNIQUE (tenant_id, name, version)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE execution_tokens (
                        token_hash VARCHAR(64) PRIMARY KEY,
                        run_id VARCHAR(64) NOT NULL,
                        tenant_id VARCHAR(64),
                        node_id VARCHAR(128) NOT NULL,
                        attempt INTEGER NOT NULL,
                        expires_at TIMESTAMPTZ NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """);
            statement.execute("""
                    CREATE INDEX idx_test_execution_tokens_run
                    ON execution_tokens (run_id, tenant_id)
                    """);
            statement.execute("""
                    CREATE TABLE workflow_recovery_leases (
                        lease_name VARCHAR(128) PRIMARY KEY,
                        owner_id VARCHAR(128) NOT NULL,
                        acquired_at TIMESTAMPTZ NOT NULL,
                        expires_at TIMESTAMPTZ NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL,
                        fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE workflow_callbacks (
                        callback_token_hash VARCHAR(64) PRIMARY KEY,
                        run_id VARCHAR(64) NOT NULL,
                        tenant_id VARCHAR(64),
                        node_id VARCHAR(128) NOT NULL,
                        callback_url TEXT NOT NULL,
                        expires_at TIMESTAMPTZ NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """);
            statement.execute("""
                    CREATE INDEX idx_test_workflow_callbacks_run
                    ON workflow_callbacks (run_id, tenant_id)
                    """);
        } catch (Exception error) {
            throw new IllegalStateException(
                    "Unable to initialize PostgreSQL workflow-run repository test schema", error);
        }
    }

    @Override
    public void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }
}
