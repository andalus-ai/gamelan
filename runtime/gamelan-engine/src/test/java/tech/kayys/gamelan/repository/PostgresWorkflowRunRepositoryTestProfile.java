package tech.kayys.gamelan.repository;

import java.util.Map;

import io.quarkus.test.junit.QuarkusTestProfile;

/**
 * Build-time configuration for exercising the PostgreSQL repository alternative.
 */
public class PostgresWorkflowRunRepositoryTestProfile implements QuarkusTestProfile {

    @Override
    public Map<String, String> getConfigOverrides() {
        return Map.of(
                "quarkus.datasource.db-kind", "postgresql",
                "gamelan.workflow.persistence.store", "postgres",
                "quarkus.arc.selected-alternatives",
                "tech.kayys.gamelan.repository.PostgresWorkflowRunRepository");
    }
}
