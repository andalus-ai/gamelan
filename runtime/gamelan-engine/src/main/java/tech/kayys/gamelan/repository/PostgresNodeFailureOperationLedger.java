package tech.kayys.gamelan.repository;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonObject;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlClient;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Persistence adapter for immutable, tenant-scoped node-failure operation outcomes.
 *
 * <p>Every method uses the supplied SQL client and deliberately does not acquire a
 * connection or start a transaction. The transaction coordinator must lock the
 * workflow-run row before looking up or inserting an operation, and must use this
 * same client for the run snapshot, execution history, and wake-up outbox.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.datasource.db-kind", stringValue = "postgresql")
@IfBuildProperty(name = "gamelan.workflow.persistence.store", stringValue = "postgres", enableIfMissing = true)
class PostgresNodeFailureOperationLedger {

    private static final Pattern SHA_256 = Pattern.compile("[0-9a-f]{64}");

    private static final String FIND_SQL = """
            SELECT node_id, attempt, request_fingerprint, outcome_status, outcome::text AS outcome
            FROM workflow_node_failure_operations
            WHERE tenant_id = $1
              AND run_id = $2
              AND idempotency_key = $3
            FOR UPDATE
            """;

    private static final String INSERT_SQL = """
            INSERT INTO workflow_node_failure_operations
                (tenant_id, run_id, idempotency_key, node_id, attempt,
                 request_fingerprint, outcome_status, outcome)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
            ON CONFLICT (tenant_id, run_id, idempotency_key) DO NOTHING
            RETURNING 1
            """;

    @Inject
    ObjectMapper objectMapper;

    Uni<Optional<StoredOperation>> find(SqlClient client, OperationKey key) {
        Objects.requireNonNull(client, "client");
        validateKey(key);

        return client.preparedQuery(FIND_SQL)
                .execute(Tuple.of(key.tenantId(), key.runId(), key.idempotencyKey()))
                .map(rows -> first(rows).map(this::toStoredOperation));
    }

    /**
     * Inserts a terminal outcome. A false result means the primary key already exists;
     * the caller must re-read it and compare the request fingerprint. Existing rows are
     * never overwritten.
     */
    Uni<Boolean> insertCompleted(
            SqlClient client,
            OperationRequest request,
            OutcomeStatus status,
            Map<String, ?> outcome) {
        Objects.requireNonNull(client, "client");
        validateRequest(request);
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(outcome, "outcome");

        // The persisted contract requires a JSON object. Encode the map directly
        // with Vert.x JSON instead of the application ObjectMapper, whose global
        // polymorphic/default-typing configuration may wrap maps as JSON arrays.
        String serializedOutcome = new JsonObject(outcome).encode();
        return client.preparedQuery(INSERT_SQL)
                .execute(Tuple.tuple()
                        .addValue(request.key().tenantId())
                        .addValue(request.key().runId())
                        .addValue(request.key().idempotencyKey())
                        .addValue(request.nodeId())
                        .addValue(request.attempt())
                        .addValue(request.requestFingerprint())
                        .addValue(status.name())
                        .addValue(serializedOutcome))
                .map(rows -> rows.rowCount() == 1);
    }

    StoredOperationComparison compare(OperationRequest request, StoredOperation stored) {
        validateRequest(request);
        Objects.requireNonNull(stored, "stored");
        if (!request.nodeId().equals(stored.nodeId())
                || request.attempt() != stored.attempt()
                || !request.requestFingerprint().equals(stored.requestFingerprint())) {
            return StoredOperationComparison.KEY_REUSE_CONFLICT;
        }
        return StoredOperationComparison.EXACT_DUPLICATE;
    }

    private Optional<Row> first(RowSet<Row> rows) {
        var iterator = rows.iterator();
        return iterator.hasNext() ? Optional.of(iterator.next()) : Optional.empty();
    }

    private StoredOperation toStoredOperation(Row row) {
        try {
            return new StoredOperation(
                    row.getString("node_id"),
                    row.getInteger("attempt"),
                    row.getString("request_fingerprint").trim(),
                    OutcomeStatus.valueOf(row.getString("outcome_status")),
                    objectMapper.readTree(jsonText(row.getValue("outcome"))));
        } catch (JsonProcessingException | IllegalArgumentException error) {
            throw new IllegalStateException("Invalid persisted node-failure operation outcome", error);
        }
    }

    private String jsonText(Object value) throws JsonProcessingException {
        if (value instanceof JsonObject jsonObject) {
            return jsonObject.encode();
        }
        if (value instanceof String text) {
            return text;
        }
        return objectMapper.writeValueAsString(value);
    }

    private static void validateKey(OperationKey key) {
        Objects.requireNonNull(key, "operation key");
        requireText(key.tenantId(), "tenantId");
        requireText(key.runId(), "runId");
        requireText(key.idempotencyKey(), "idempotencyKey");
        if (key.tenantId().length() > 64 || key.runId().length() > 64
                || key.idempotencyKey().length() > 256) {
            throw new IllegalArgumentException("Node-failure operation key exceeds the database column limit");
        }
    }

    private static void validateRequest(OperationRequest request) {
        Objects.requireNonNull(request, "request");
        validateKey(request.key());
        requireText(request.nodeId(), "nodeId");
        if (request.nodeId().length() > 128) {
            throw new IllegalArgumentException("nodeId exceeds the database column limit");
        }
        if (request.attempt() < 0) {
            throw new IllegalArgumentException("attempt must not be negative");
        }
        if (request.requestFingerprint() == null
                || !SHA_256.matcher(request.requestFingerprint()).matches()) {
            throw new IllegalArgumentException("requestFingerprint must be a lowercase SHA-256 hex digest");
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    record OperationKey(String tenantId, String runId, String idempotencyKey) {
    }

    record OperationRequest(
            OperationKey key,
            String nodeId,
            int attempt,
            String requestFingerprint) {
    }

    record StoredOperation(
            String nodeId,
            int attempt,
            String requestFingerprint,
            OutcomeStatus status,
            JsonNode outcome) {
    }

    enum OutcomeStatus {
        APPLIED,
        STALE
    }

    enum StoredOperationComparison {
        EXACT_DUPLICATE,
        KEY_REUSE_CONFLICT
    }
}
