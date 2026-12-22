package tech.kayys.gamelan.repository;

import java.util.Objects;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.vertx.mutiny.sqlclient.Pool;
import tech.kayys.gamelan.engine.repository.WorkflowDefinitionRepository;

/**
 * Creates an independently constructed PostgreSQL repository adapter for recovery tests.
 *
 * <p>The adapter still talks to the same durable Testcontainers database, but does not
 * reuse the CDI-managed repository instance from the setup phase.</p>
 */
public final class PostgresWorkflowRunRepositoryTestFactory {

    private PostgresWorkflowRunRepositoryTestFactory() {
    }

    public static PostgresWorkflowRunRepository newInstance(
            Pool pgPool,
            ObjectMapper objectMapper,
            WorkflowDefinitionRepository definitionRepository) {
        PostgresWorkflowRunRepository repository = new PostgresWorkflowRunRepository();
        repository.pgPool = Objects.requireNonNull(pgPool, "PostgreSQL pool is required");
        repository.objectMapper = Objects.requireNonNull(objectMapper, "ObjectMapper is required");
        repository.definitionRepository = Objects.requireNonNull(
                definitionRepository, "Workflow definition repository is required");
        return repository;
    }
}
