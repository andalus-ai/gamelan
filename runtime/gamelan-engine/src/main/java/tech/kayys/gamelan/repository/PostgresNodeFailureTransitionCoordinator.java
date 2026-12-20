package tech.kayys.gamelan.repository;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlClient;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.event.ExecutionEvent;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

/**
 * Coordinates the complete PostgreSQL node-failure write boundary.
 *
 * <p>The workflow row lock serializes operations for a run, including the first use of
 * an idempotency key (where no ledger row exists yet). The ledger, snapshot, history,
 * and wake-up outbox all use the single transaction client supplied by Pool.</p>
 *
 * <p>The operation outcome is inserted before applying the remaining writes, but only
 * inside the same uncommitted transaction. It is never visible as a provisional
 * operation: any later failure rolls the entire transaction back.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.datasource.db-kind", stringValue = "postgresql")
@IfBuildProperty(name = "gamelan.workflow.persistence.store", stringValue = "postgres", enableIfMissing = true)
class PostgresNodeFailureTransitionCoordinator {

    private static final String LOCK_RUN_SQL = """
            SELECT version, event_sequence
            FROM workflow_runs
            WHERE run_id = $1
              AND tenant_id = $2
            FOR UPDATE
            """;

    @Inject
    Pool pgPool;

    @Inject
    PostgresNodeFailureOperationLedger operationLedger;

    @Inject
    PostgresWorkflowRunSnapshotWriter snapshotWriter;

    @Inject
    PostgresExecutionHistoryRepository historyRepository;

    @Inject
    PostgresWorkflowRunWakeupOutbox wakeupOutbox;

    @Inject
    ObjectMapper objectMapper;

    Uni<FailureTransitionResult> commit(FailureTransition command) {
        validate(command);
        var request = command.operationRequest();
        var key = request.key();
        WorkflowRunId runId = WorkflowRunId.of(key.runId());
        TenantId tenantId = TenantId.of(key.tenantId());

        return pgPool.withTransaction(connection -> connection.preparedQuery(LOCK_RUN_SQL)
                .execute(Tuple.of(key.runId(), key.tenantId()))
                .flatMap(rows -> {
                    Row runRow = first(rows).orElseThrow(() ->
                            new IllegalStateException("Workflow run does not exist for supplied tenant"));
                    Long persistenceRevision = runRow.getLong("version");
                    if (persistenceRevision == null) {
                        return Uni.createFrom().failure(new IllegalStateException(
                                "Persisted workflow run has no optimistic version"));
                    }
                    long currentPersistenceRevision = persistenceRevision;
                    Long eventSequence = runRow.getLong("event_sequence");
                    if (eventSequence == null || eventSequence < 0) {
                        return Uni.createFrom().failure(new IllegalStateException(
                                "Persisted workflow run has no valid event sequence"));
                    }
                    long currentEventSequence = eventSequence;

                    return operationLedger.find(connection, key)
                            .flatMap(existing -> {
                                if (existing.isPresent()) {
                                    return duplicateOrConflict(request, existing.get());
                                }
                                if (currentPersistenceRevision != command.expectedPersistenceRevision()) {
                                    return persistStale(connection, request, command.expectedPersistenceRevision(), currentPersistenceRevision);
                                }
                                long expectedNextEventSequence = Math.addExact(
                                        currentEventSequence, command.events().size());
                                if (command.snapshot().getEventSequence() != expectedNextEventSequence) {
                                    return Uni.createFrom().failure(new IllegalArgumentException(
                                            "Snapshot event sequence must equal the persisted watermark plus the committed event count"));
                                }
                                return persistApplied(
                                        connection, command, request, runId, tenantId);
                            });
                }));
    }

    private Uni<FailureTransitionResult> duplicateOrConflict(
            PostgresNodeFailureOperationLedger.OperationRequest request,
            PostgresNodeFailureOperationLedger.StoredOperation stored) {
        if (operationLedger.compare(request, stored)
                == PostgresNodeFailureOperationLedger.StoredOperationComparison.KEY_REUSE_CONFLICT) {
            return Uni.createFrom().failure(new IdempotencyKeyReuseException(
                    "Idempotency key was already used for a different node-failure request"));
        }
        return Uni.createFrom().item(new FailureTransitionResult(
                TransitionStatus.DUPLICATE, stored.status(), stored.outcome()));
    }

    private Uni<FailureTransitionResult> persistStale(
            SqlClient client,
            PostgresNodeFailureOperationLedger.OperationRequest request,
            long expectedPersistenceRevision,
            long currentPersistenceRevision) {
        Map<String, Object> outcome = Map.of(
                "status", TransitionStatus.STALE.name(),
                "expectedPersistenceRevision", expectedPersistenceRevision,
                "currentPersistenceRevision", currentPersistenceRevision);
        return operationLedger.insertCompleted(
                        client, request, PostgresNodeFailureOperationLedger.OutcomeStatus.STALE, outcome)
                .flatMap(inserted -> {
                    if (!inserted) {
                        return operationLedger.find(client, request.key())
                                .flatMap(existing -> existing
                                        .map(stored -> duplicateOrConflict(request, stored))
                                        .orElseGet(() -> Uni.createFrom().failure(
                                                new IllegalStateException("Operation ledger insert conflicted without a visible row"))));
                    }
                    return Uni.createFrom().item(new FailureTransitionResult(
                            TransitionStatus.STALE,
                            PostgresNodeFailureOperationLedger.OutcomeStatus.STALE,
                            objectMapper.valueToTree(outcome)));
                });
    }

    private Uni<FailureTransitionResult> persistApplied(
            SqlClient client,
            FailureTransition command,
            PostgresNodeFailureOperationLedger.OperationRequest request,
            WorkflowRunId runId,
            TenantId tenantId) {
        Map<String, Object> outcome = Map.of(
                "status", TransitionStatus.APPLIED.name(),
                "expectedPersistenceRevision", command.expectedPersistenceRevision(),
                "nextPersistenceRevision", command.expectedPersistenceRevision() + 1,
                "eventSequence", command.snapshot().getEventSequence(),
                "wakeupReason", command.wakeupEvent().reason());

        return operationLedger.insertCompleted(
                        client, request, PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED, outcome)
                .flatMap(inserted -> {
                    if (!inserted) {
                        return operationLedger.find(client, request.key())
                                .flatMap(existing -> existing
                                        .map(stored -> duplicateOrConflict(request, stored))
                                        .orElseGet(() -> Uni.createFrom().failure(
                                                new IllegalStateException("Operation ledger insert conflicted without a visible row"))));
                    }

                    return snapshotWriter.update(client, command.snapshot(), command.expectedPersistenceRevision())
                            .flatMap(writeResult -> {
                                if (writeResult != PostgresWorkflowRunSnapshotWriter.SnapshotWriteResult.UPDATED) {
                                    return Uni.createFrom().failure(new IllegalStateException(
                                            "Locked workflow run snapshot changed unexpectedly; rolling back node-failure transaction"));
                                }
                                return historyRepository.appendEvents(
                                                client, runId, tenantId, command.events())
                                        .chain(() -> wakeupOutbox.enqueue(client, command.wakeupEvent()))
                                        .map(intent -> new FailureTransitionResult(
                                                TransitionStatus.APPLIED,
                                                PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED,
                                                objectMapper.valueToTree(outcome)));
                            });
                });
    }

    private Optional<Row> first(RowSet<Row> rows) {
        var iterator = rows.iterator();
        return iterator.hasNext() ? Optional.of(iterator.next()) : Optional.empty();
    }

    static void validate(FailureTransition command) {
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(command.operationRequest(), "operationRequest");
        Objects.requireNonNull(command.snapshot(), "snapshot");
        Objects.requireNonNull(command.events(), "events");
        Objects.requireNonNull(command.wakeupEvent(), "wakeupEvent");
        if (command.expectedPersistenceRevision() < 0) {
            throw new IllegalArgumentException("expectedPersistenceRevision must not be negative");
        }
        var key = command.operationRequest().key();
        if (!key.runId().equals(command.snapshot().getRunId())
                || !key.tenantId().equals(command.snapshot().getTenantId())) {
            throw new IllegalArgumentException("Operation identity and snapshot tenant/run must match");
        }
        if (!key.runId().equals(command.wakeupEvent().runId())
                || !key.tenantId().equals(command.wakeupEvent().tenantId())) {
            throw new IllegalArgumentException("Operation identity and wake-up tenant/run must match");
        }
        if (command.snapshot().getPersistenceRevision() == null
                || command.snapshot().getPersistenceRevision() != command.expectedPersistenceRevision()) {
            throw new IllegalArgumentException("Snapshot persistence revision must equal expectedPersistenceRevision");
        }
        if (command.events().stream().anyMatch(event -> !key.runId().equals(event.runId().value()))) {
            throw new IllegalArgumentException("All execution events must belong to the operation run");
        }
        var nodeExecutions = command.snapshot().getNodeExecutions();
        var nodeExecution = nodeExecutions != null ? nodeExecutions.get(command.operationRequest().nodeId()) : null;
        if (nodeExecution == null
                || !command.operationRequest().nodeId().equals(nodeExecution.nodeId())
                || nodeExecution.attempt() != command.operationRequest().attempt()) {
            throw new IllegalArgumentException("Snapshot must contain the requested node at the requested attempt");
        }
    }

    record FailureTransition(
            PostgresNodeFailureOperationLedger.OperationRequest operationRequest,
            WorkflowRunEntity snapshot,
            long expectedPersistenceRevision,
            List<ExecutionEvent> events,
            WorkflowRunUpdateEvent wakeupEvent) {
        FailureTransition {
            events = List.copyOf(events);
        }
    }

    record FailureTransitionResult(
            TransitionStatus status,
            PostgresNodeFailureOperationLedger.OutcomeStatus operationStatus,
            JsonNode outcome) {
    }

    enum TransitionStatus {
        APPLIED,
        DUPLICATE,
        STALE
    }

    static final class IdempotencyKeyReuseException extends IllegalStateException {
        IdempotencyKeyReuseException(String message) {
            super(message);
        }
    }
}
