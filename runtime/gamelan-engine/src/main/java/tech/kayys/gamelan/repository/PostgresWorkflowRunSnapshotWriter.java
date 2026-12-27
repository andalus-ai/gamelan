package tech.kayys.gamelan.repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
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
                context_variables = $5::text::jsonb,
                node_executions = $6::text::jsonb,
                execution_path = $7::text::jsonb,
                suspension_info = $8::text::jsonb,
                pending_signals = $9::text::jsonb,
                compensation_state = $10::text::jsonb,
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

    private volatile ObjectMapper snapshotMapper;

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
                    .addValue(writeJson(snapshot.getContextVariables()))
                    .addValue(writeJson(snapshot.getNodeExecutions()))
                    .addValue(writeJson(snapshot.getExecutionPath()))
                    .addValue(writeJson(snapshot.getSuspensionInfo()))
                    .addValue(writeJson(snapshot.getPendingSignals()))
                    .addValue(writeJson(snapshot.getCompensationState()))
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
     * Serializes a snapshot column value to JSON text, or {@code null} for SQL {@code NULL}.
     *
     * <p>The text is bound to a {@code $N::text::jsonb} placeholder. Casting through
     * {@code text} makes PostgreSQL parse the text itself as a JSON document and keep every
     * digit. Binding the same {@code String} to a {@code $N::jsonb} placeholder instead makes
     * the Vert.x client store it as a JSON <em>string scalar</em> (the text, quoted), so that
     * operators such as {@code node_executions -> 'node-1'} return {@code NULL}.
     */
    private String writeJson(Object value) throws JsonProcessingException {
        return value == null ? null : snapshotMapper().writeValueAsString(value);
    }

    /**
     * A copy of the injected mapper that writes dates and durations as ISO-8601 text instead
     * of epoch numbers, so persisted deadlines such as {@code retryAt} are readable and
     * queryable in SQL (for example {@code (node_executions -> 'n' ->> 'retryAt')::timestamptz})
     * and keep nanosecond precision. Readers accept both forms. Created on first use because
     * the injected mapper is assigned after construction.
     */
    private ObjectMapper snapshotMapper() {
        ObjectMapper mapper = snapshotMapper;
        if (mapper == null) {
            mapper = objectMapper.copy()
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
            snapshotMapper = mapper;
        }
        return mapper;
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
