package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.event.ExecutionEvent;
import tech.kayys.gamelan.engine.event.GenericExecutionEvent;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;
import tech.kayys.gamelan.engine.error.ErrorSnapshot;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

@QuarkusTest
@QuarkusTestResource(value = PostgresNodeFailureTransitionTestResource.class, restrictToAnnotatedClass = true)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresNodeFailureTransitionIntegrationTest {

    private static final String TENANT_ID = "tenant-atomic";
    private static final String RUN_ID = "run-atomic";
    private static final String IDEMPOTENCY_KEY = "failure-operation-1";
    private static final String FINGERPRINT = "a".repeat(64);

    @Inject
    PostgresNodeFailureTransitionCoordinator coordinator;

    @Inject
    Pool pgPool;

    @BeforeEach
    void resetDatabase() {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("""
                TRUNCATE TABLE workflow_node_failure_operations,
                               workflow_run_wakeup_outbox,
                               workflow_events,
                               workflow_runs
                """).execute());
        seedRun(0);
    }

    @Test
    void appliedTransitionCommitsSnapshotHistoryLedgerAndWakeupTogether() {
        var result = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command(0, event("event-applied"))));

        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.APPLIED, result.status());
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(1L, runVersion());
        assertEquals("APPLIED", scalarText(
                "SELECT outcome_status FROM workflow_node_failure_operations"));
        assertEquals("object", scalarText(
                "SELECT jsonb_typeof(outcome) FROM workflow_node_failure_operations"));
    }

    @Test
    void multiEventTransitionAdvancesEventWatermarkByCommittedEventCountButRevisionOnce() {
        var command = command(0, List.of(event("event-multi-1"), event("event-multi-2")), "node-failed");

        var result = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command));

        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.APPLIED, result.status());
        assertEquals(2L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(2L, scalarLong("SELECT event_sequence FROM workflow_runs WHERE run_id = '" + RUN_ID + "'"));
        assertEquals(1L, runVersion(), "the snapshot persistence revision advances once per row update");
    }

    @Test
    void persistedRetryDueTimeSurvivesAcknowledgedWakeupOutbox() {
        Instant retryAt = Instant.parse("2026-12-21T12:00:00Z");
        var result = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command(
                0,
                List.of(event("event-retry-persisted")),
                "retry-scheduled",
                retryAt)));

        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.APPLIED, result.status());
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));

        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                DELETE FROM workflow_run_wakeup_outbox
                WHERE run_id = $1 AND tenant_id = $2
                """)
                .execute(Tuple.of(RUN_ID, TENANT_ID))
                );

        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        String persistedRetryAt = PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                SELECT node_executions -> 'node-1' ->> 'retryAt'
                FROM workflow_runs
                WHERE run_id = $1 AND tenant_id = $2
                """)
                .execute(Tuple.of(RUN_ID, TENANT_ID))
                )
                .iterator().next().getString(0);

        assertEquals(retryAt, Instant.parse(persistedRetryAt),
                "the retry deadline must remain recoverable from the durable run snapshot after outbox acknowledgement");
    }

    @Test
    void historyFailureRollsBackLedgerSnapshotAndWakeup() {
        insertExistingEvent("event-conflict");

        assertThrows(RuntimeException.class,
                () -> PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command(0, event("event-conflict")))));

        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(0L, runVersion());
    }

    @Test
    void outboxFailureRollsBackLedgerSnapshotAndHistory() {
        var command = command(0, event("event-outbox-failure"), "x".repeat(129));

        assertThrows(RuntimeException.class,
                () -> PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command)));

        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(0L, runVersion());
    }

    @Test
    void exactReplayReturnsDuplicateWithoutRepeatingSideEffects() {
        var command = command(0, event("event-duplicate"));

        var first = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command));
        var replay = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command));

        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.APPLIED, first.status());
        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.DUPLICATE, replay.status());
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(1L, runVersion());
    }

    @Test
    void concurrentFirstUseOfSameKeyAppliesOnlyOnce() {
        var command = command(0, event("event-concurrent"));

        var results = PostgresReactiveTestSupport.awaitInContext(() -> Uni.combine().all()
                .unis(coordinator.commit(command), coordinator.commit(command))
                .asTuple());

        var statuses = List.of(results.getItem1().status(), results.getItem2().status());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == PostgresNodeFailureTransitionCoordinator.TransitionStatus.APPLIED)
                .count());
        assertEquals(1L, statuses.stream()
                .filter(status -> status == PostgresNodeFailureTransitionCoordinator.TransitionStatus.DUPLICATE)
                .count());
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(1L, runVersion());
    }

    @Test
    void reusingKeyWithDifferentFingerprintIsRejectedWithoutMutation() {
        var original = command(0, event("event-key-conflict"));
        PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(original));

        var changedRequest = new PostgresNodeFailureOperationLedger.OperationRequest(
                new PostgresNodeFailureOperationLedger.OperationKey(TENANT_ID, RUN_ID, IDEMPOTENCY_KEY),
                "node-1", 1, "b".repeat(64));
        var changed = command(changedRequest, 0, event("event-key-conflict-replay"));

        assertThrows(PostgresNodeFailureTransitionCoordinator.IdempotencyKeyReuseException.class,
                () -> PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(changed)));

        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_node_failure_operations"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(1L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(1L, runVersion());
    }

    @Test
    void staleVersionPersistsReplayableOutcomeWithoutOtherWrites() {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("UPDATE workflow_runs SET version = 1 WHERE run_id = '" + RUN_ID + "'")
                .execute());

        var result = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command(0, event("event-stale"))));
        var replay = PostgresReactiveTestSupport.awaitInContext(() -> coordinator.commit(command(0, event("event-stale"))));

        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.STALE, result.status());
        assertEquals(PostgresNodeFailureTransitionCoordinator.TransitionStatus.DUPLICATE, replay.status());
        assertEquals("STALE", scalarText(
                "SELECT outcome_status FROM workflow_node_failure_operations"));
        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_events"));
        assertEquals(0L, count("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));
        assertEquals(1L, runVersion());
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            long expectedVersion,
            GenericExecutionEvent event) {
        return command(expectedVersion, List.of(event), "node-failed");
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            long expectedVersion,
            GenericExecutionEvent event,
            String wakeupReason) {
        return command(expectedVersion, List.of(event), wakeupReason);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            long expectedVersion,
            List<GenericExecutionEvent> events,
            String wakeupReason) {
        return command(expectedVersion, events, wakeupReason, null);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            long expectedVersion,
            List<GenericExecutionEvent> events,
            String wakeupReason,
            Instant retryAt) {
        var request = new PostgresNodeFailureOperationLedger.OperationRequest(
                new PostgresNodeFailureOperationLedger.OperationKey(TENANT_ID, RUN_ID, IDEMPOTENCY_KEY),
                "node-1", 1, FINGERPRINT);
        return command(request, expectedVersion, events, wakeupReason, retryAt);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            PostgresNodeFailureOperationLedger.OperationRequest request,
            long expectedVersion,
            GenericExecutionEvent event) {
        return command(request, expectedVersion, List.of(event), "node-failed");
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            PostgresNodeFailureOperationLedger.OperationRequest request,
            long expectedVersion,
            GenericExecutionEvent event,
            String wakeupReason) {
        return command(request, expectedVersion, List.of(event), wakeupReason);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            PostgresNodeFailureOperationLedger.OperationRequest request,
            long expectedVersion,
            List<GenericExecutionEvent> events,
            String wakeupReason) {
        return command(request, expectedVersion, events, wakeupReason, null);
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition command(
            PostgresNodeFailureOperationLedger.OperationRequest request,
            long expectedVersion,
            List<GenericExecutionEvent> events,
            String wakeupReason,
            Instant retryAt) {
        WorkflowRunEntity snapshot = new WorkflowRunEntity();
        snapshot.setTenantId(TENANT_ID);
        snapshot.setRunId(RUN_ID);
        snapshot.setPersistenceRevision(expectedVersion);
        snapshot.setEventSequence(events.size());
        snapshot.setStatus(RunStatus.RUNNING);
        snapshot.setNodeExecutions(Map.of(
                "node-1", new NodeExecutionSnapshot(
                        "node-1",
                        retryAt != null ? "RETRYING" : "FAILED",
                        1,
                        null,
                        null,
                        retryAt,
                        Map.of(),
                        null,
                        null)));
        List<ExecutionEvent> committedEvents = new ArrayList<>(events);

        return new PostgresNodeFailureTransitionCoordinator.FailureTransition(
                request,
                snapshot,
                expectedVersion,
                committedEvents,
                new WorkflowRunUpdateEvent(RUN_ID, TENANT_ID, wakeupReason));
    }

    private PostgresNodeFailureTransitionCoordinator.FailureTransition retryableCommand(
            long expectedVersion,
            GenericExecutionEvent event,
            Instant retryAt) {
        var request = new PostgresNodeFailureOperationLedger.OperationRequest(
                new PostgresNodeFailureOperationLedger.OperationKey(TENANT_ID, RUN_ID, IDEMPOTENCY_KEY),
                "node-1", 1, FINGERPRINT);
        WorkflowRunEntity snapshot = new WorkflowRunEntity();
        snapshot.setTenantId(TENANT_ID);
        snapshot.setRunId(RUN_ID);
        snapshot.setPersistenceRevision(expectedVersion);
        snapshot.setEventSequence(1);
        snapshot.setStatus(RunStatus.RUNNING);
        snapshot.setNodeExecutions(Map.of(
                "node-1", new NodeExecutionSnapshot(
                        "node-1",
                        "RETRYING",
                        2,
                        null,
                        null,
                        retryAt,
                        Map.of(),
                        new ErrorSnapshot("TEST_RETRYABLE_FAILURE", "Synthetic retry failure", "", Map.of()),
                        null)));
        return new PostgresNodeFailureTransitionCoordinator.FailureTransition(
                request,
                snapshot,
                expectedVersion,
                List.of(event),
                new WorkflowRunUpdateEvent(RUN_ID, TENANT_ID, "node-retry-scheduled"));
    }

    private GenericExecutionEvent event(String eventId) {
        return new GenericExecutionEvent(
                eventId,
                WorkflowRunId.of(RUN_ID),
                "NodeFailed",
                "Node execution failed",
                Instant.now(),
                Map.of("tenantId", TENANT_ID, "nodeId", "node-1", "attempt", 1));
    }

    private void seedRun(long version) {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                INSERT INTO workflow_runs
                    (run_id, tenant_id, definition_id, status, version)
                VALUES ($1, $2, 'definition-1', 'RUNNING', $3)
                """)
                .execute(Tuple.of(RUN_ID, TENANT_ID, version))
                );
    }

    private void insertExistingEvent(String eventId) {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                INSERT INTO workflow_events
                    (event_id, run_id, tenant_id, event_type, sequence_number,
                     event_data, occurred_at, metadata)
                VALUES ($1, $2, $3, 'NodeFailed', 1, '{}'::jsonb, NOW(), '{}'::jsonb)
                """)
                .execute(Tuple.of(eventId, RUN_ID, TENANT_ID))
                );
    }

    private long count(String sql) {
        return PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query(sql).execute()).iterator().next().getLong(0);
    }

    private long runVersion() {
        return PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("SELECT version FROM workflow_runs WHERE run_id = $1")
                .execute(Tuple.of(RUN_ID))
                ).iterator().next().getLong(0);
    }

    private long scalarLong(String sql) {
        return PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query(sql).execute()).iterator().next().getLong(0);
    }

    private String scalarText(String sql) {
        return PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query(sql).execute()).iterator().next().getString(0);
    }
}
