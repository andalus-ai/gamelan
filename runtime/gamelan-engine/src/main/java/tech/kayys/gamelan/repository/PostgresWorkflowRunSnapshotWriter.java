package tech.kayys.gamelan.repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.sqlclient.SqlClient;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.domain.WorkflowRunEntity;

/**
 * Writes the supported workflow-run snapshot columns through a caller-owned SQL client.
 *
 * <p>The caller must provide a client bound to the transaction that also writes the
 * operation ledger, execution history, and wake-up outbox. This class never starts or
 * commits a transaction.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.datasource.db-kind", stringValue = "postgresql")
@IfBuildProperty(name = "gamelan.workflow.persistence.store", stringValue = "postgres", enableIfMissing = true)
class PostgresWorkflowRunSnapshotWriter {

    private static final String UPDATE_SQL = """
            UPDATE workflow_runs
            SET status = $4,
                context_variables = $5::jsonb,
                node_executions = $6::jsonb,
                execution_path = $7::jsonb,
                suspension_info = $8::jsonb,
                pending_signals = $9::jsonb,
                compensation_state = $10::jsonb,
                started_at = $11,
                completed_at = $12,
                event_sequence = $13
            WHERE run_id = $1
              AND tenant_id = $2
              AND version = $3
            RETURNING version
            """;

    @Inject
    ObjectMapper objectMapper;

    /**
     * Applies the snapshot only when the row belongs to the supplied tenant and its
     * current version equals {@code expectedPersistenceRevision}. The database trigger owns both
     * {@code version} increment and {@code last_updated_at}.
     *
     * @return UPDATED when one row was changed; STALE_OR_MISSING when no row matched
     */
    Uni<SnapshotWriteResult> update(
            SqlClient client,
            WorkflowRunEntity snapshot,
            long expectedPersistenceRevision) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(snapshot, "snapshot");
        if (snapshot.getRunId() == null || snapshot.getRunId().isBlank()
                || snapshot.getTenantId() == null || snapshot.getTenantId().isBlank()) {
            return Uni.createFrom().failure(
                    new IllegalArgumentException("Workflow run and tenant identifiers are required"));
        }
        if (snapshot.getStatus() == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("Workflow run status is required"));
        }
        if (expectedPersistenceRevision < 0) {
            return Uni.createFrom().failure(new IllegalArgumentException("Expected version must not be negative"));
        }

        try {
            Tuple parameters = Tuple.tuple()
                    .addValue(snapshot.getRunId())
                    .addValue(snapshot.getTenantId())
                    .addValue(expectedPersistenceRevision)
                    .addValue(snapshot.getStatus().name())
                    .addValue(toJsonParameter(snapshot.getContextVariables()))
                    .addValue(toJsonParameter(snapshot.getNodeExecutions()))
                    .addValue(toJsonParameter(snapshot.getExecutionPath()))
                    .addValue(toJsonParameter(snapshot.getSuspensionInfo()))
                    .addValue(toJsonParameter(snapshot.getPendingSignals()))
                    .addValue(toJsonParameter(snapshot.getCompensationState()))
                    .addValue(timestamptz(snapshot.getStartedAt()))
                    .addValue(timestamptz(snapshot.getCompletedAt()))
                    .addValue(snapshot.getEventSequence());

            return client.preparedQuery(UPDATE_SQL)
                    .execute(parameters)
                    .map(rows -> rows.rowCount() == 1
                            ? SnapshotWriteResult.UPDATED
                            : SnapshotWriteResult.STALE_OR_MISSING);
        } catch (JsonProcessingException error) {
            return Uni.createFrom().failure(error);
        }
    }

    /**
     * Converts a snapshot column value into a parameter the PostgreSQL client encodes as a
     * JSON document for a {@code ::jsonb} placeholder.
     *
     * <p>A Java {@code String} bound to a {@code jsonb} parameter is stored as a JSON
     * <em>string scalar</em> (the text, quoted), so {@code node_executions -> 'node-1'}
     * and similar operators then find nothing. The value is therefore serialized with the
     * injected mapper (keeping its module configuration), re-read as plain maps and lists,
     * and bound as a {@link JsonObject} or {@link JsonArray}. A {@code null} value stays a
     * SQL {@code NULL}.
     */
    @SuppressWarnings("unchecked")
    private Object toJsonParameter(Object value) throws JsonProcessingException {
        if (value == null) {
            return null;
        }
        Object tree = objectMapper.readValue(objectMapper.writeValueAsString(value), Object.class);
        if (tree instanceof Map<?, ?> map) {
            return new JsonObject((Map<String, Object>) map);
        }
        if (tree instanceof List<?> list) {
            return new JsonArray((List<Object>) list);
        }
        return tree;
    }

    /**
     * The Vert.x PostgreSQL client binds a {@code timestamptz} parameter only as an
     * {@link OffsetDateTime}; a plain {@link Instant} fails with "can not be coerced".
     */
    private static OffsetDateTime timestamptz(Instant value) {
        return value == null ? null : OffsetDateTime.ofInstant(value, ZoneOffset.UTC);
    }

    enum SnapshotWriteResult {
        UPDATED,
        STALE_OR_MISSING
    }
}
