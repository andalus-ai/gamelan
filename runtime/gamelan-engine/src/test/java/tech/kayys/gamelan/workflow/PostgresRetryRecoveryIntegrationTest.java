package tech.kayys.gamelan.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.mock;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.InjectMock;
import io.micrometer.core.instrument.Metrics;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.event.WorkflowRunUpdateEvent;
import tech.kayys.gamelan.engine.event.WorkflowRunWakeupPublisher;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.repository.WorkflowDefinitionRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.scheduler.RetryManager;
import tech.kayys.gamelan.repository.PostgresReactiveTestSupport;
import tech.kayys.gamelan.repository.PostgresWorkflowRunRepositoryTestFactory;
import tech.kayys.gamelan.repository.PostgresWorkflowRunRepositoryTestResource;

@QuarkusTest
@io.quarkus.test.junit.TestProfile(tech.kayys.gamelan.repository.PostgresWorkflowRunRepositoryTestProfile.class)
@QuarkusTestResource(value = PostgresWorkflowRunRepositoryTestResource.class, restrictToAnnotatedClass = true)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresRetryRecoveryIntegrationTest {

    private static final NodeId NODE_ID = NodeId.of("retry-node");
    private static final Duration RETRY_DELAY = Duration.ofMinutes(2);
    // Retry deadlines use millisecond precision on purpose. A run saved through Hibernate comes back from
    // the json column with a nanosecond Instant rounded to about 16-17 significant digits (observed:
    // ...084399787Z -> ...084399700Z), which looks like a numeric epoch passing through a double.
    // Millisecond values survive exactly, and the test asserts that recovery neither moves nor rewrites
    // the stored deadline. See the PR description for the open question about Hibernate's JSON mapper.

    @Inject
    WorkflowRunRepository workflowRunRepository;

    @Inject
    WorkflowDefinitionRepository workflowDefinitionRepository;

    @Inject
    Pool pgPool;

    @Inject
    ObjectMapper objectMapper;

    private final RetryManager retryManager = mock(RetryManager.class);

    @BeforeEach
    void resetDatabaseAndRetryManager() {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("""
                CREATE TABLE IF NOT EXISTS workflow_run_wakeup_outbox (
                    wakeup_key VARCHAR(256) PRIMARY KEY,
                    intent_id VARCHAR(64) NOT NULL UNIQUE,
                    run_id VARCHAR(64) NOT NULL,
                    tenant_id VARCHAR(128),
                    reason VARCHAR(128) NOT NULL,
                    event_payload JSONB NOT NULL
                )
                """).execute());
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("""
                TRUNCATE TABLE workflow_run_wakeup_outbox,
                               workflow_callbacks,
                               execution_tokens,
                               workflow_runs,
                               workflow_definitions
                """).execute());
        reset(retryManager);
        when(retryManager.scheduleRetry(any(), any(), any(), anyInt(), any(Duration.class)))
                .thenReturn(Uni.createFrom().voidItem());
    }

    @Test
    void reconstructsFutureRetriesFromPostgresAfterWakeupAcknowledgementAcrossFreshRecoveryServices() {
        TenantId tenantA = TenantId.of("retry-tenant-a");
        TenantId tenantB = TenantId.of("retry-tenant-b");
        Instant retryAtA = Instant.now().plus(RETRY_DELAY).truncatedTo(ChronoUnit.MILLIS);
        Instant retryAtB = retryAtA.plusSeconds(15);

        WorkflowRunId runA = persistRetryableRun(tenantA, "retry-definition-a", retryAtA);
        WorkflowRunId runB = persistRetryableRun(tenantB, "retry-definition-b", retryAtB);

        assertPersistedRetry(tenantA, runA, retryAtA);
        assertPersistedRetry(tenantB, runB, retryAtB);

        insertWakeup(runA, tenantA);
        insertWakeup(runB, tenantB);
        acknowledgeWakeups();

        assertEquals(0L, scalarLong("SELECT COUNT(*) FROM workflow_run_wakeup_outbox"));

        WorkflowRecoveryService firstRecoveryService = newRecoveryService();
        WorkflowRecoveryService.RecoverySweepResult first =
                PostgresReactiveTestSupport.awaitInContext(
                        () -> firstRecoveryService.recoverActiveRuns());

        assertEquals(2, first.scannedRuns());
        assertEquals(2, first.retryWakeups());
        assertEquals(0, first.dueRetries());

        verify(retryManager).scheduleRetry(
                eq(runA), eq(tenantA), eq(NODE_ID), eq(2), any(Duration.class));
        verify(retryManager).scheduleRetry(
                eq(runB), eq(tenantB), eq(NODE_ID), eq(2), any(Duration.class));

        // Both the recovery service and repository adapter are newly constructed. Only
        // PostgreSQL and the definition repository remain shared across this restart boundary.
        WorkflowRecoveryService restartedRecoveryService = newRecoveryService();
        WorkflowRecoveryService.RecoverySweepResult restarted =
                PostgresReactiveTestSupport.awaitInContext(
                        () -> restartedRecoveryService.recoverActiveRuns());

        assertEquals(2, restarted.scannedRuns());
        assertEquals(2, restarted.retryWakeups());
        assertEquals(0, restarted.dueRetries());

        verify(retryManager, times(2)).scheduleRetry(
                eq(runA), eq(tenantA), eq(NODE_ID), eq(2), any(Duration.class));
        verify(retryManager, times(2)).scheduleRetry(
                eq(runB), eq(tenantB), eq(NODE_ID), eq(2), any(Duration.class));

        // Recovery is discovery/scheduling only. It must not consume another attempt
        // or rewrite the authoritative retry deadline.
        assertPersistedRetry(tenantA, runA, retryAtA);
        assertPersistedRetry(tenantB, runB, retryAtB);
    }

    @Test
    void publishesWakeupForDueRetryFromPostgresAfterWakeupAcknowledgement() {
        TenantId tenant = TenantId.of("due-retry-tenant");
        Instant retryAt = Instant.now().minusSeconds(5).truncatedTo(ChronoUnit.MILLIS);

        WorkflowRunId runId = persistRetryableRun(tenant, "due-retry-definition", retryAt);
        insertWakeup(runId, tenant);
        acknowledgeWakeups();

        WorkflowRunWakeupPublisher wakeupPublisher = mock(WorkflowRunWakeupPublisher.class);
        when(wakeupPublisher.publish(any(WorkflowRunUpdateEvent.class)))
                .thenReturn(Uni.createFrom().voidItem());

        WorkflowRecoveryService recoveryService = newRecoveryService();
        recoveryService.wakeupPublisher = wakeupPublisher;

        WorkflowRecoveryService.RecoverySweepResult result =
                PostgresReactiveTestSupport.awaitInContext(
                        () -> recoveryService.recoverActiveRuns());

        assertEquals(1, result.scannedRuns());
        assertEquals(1, result.dueRetries());
        assertEquals(0, result.retryWakeups());
        verify(wakeupPublisher).publish(argThat(event ->
                event != null
                        && event.runId().equals(runId.value())
                        && tenant.value().equals(event.tenantId())
                        && event.reason().equals("recovery-wakeup")));
        verify(retryManager, never()).scheduleRetry(
                any(), any(), any(), anyInt(), any(Duration.class));

        // Due-retry recovery publishes a level-triggered run wake-up; it does not
        // consume the retry attempt or rewrite the persisted retry deadline.
        assertPersistedRetry(tenant, runId, retryAt);
    }

    /**
     * Persists a run whose node is waiting to retry and returns the id the run was given.
     * {@link WorkflowRun#create} generates the id, so callers must use the returned value.
     */
    private WorkflowRunId persistRetryableRun(
            TenantId tenantId,
            String definitionId,
            Instant retryAt) {
        NodeDefinition node = new NodeDefinition(
                NODE_ID,
                "retry node",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.DEFAULT,
                Duration.ZERO,
                false);
        WorkflowDefinition definition = new WorkflowDefinition(
                WorkflowDefinitionId.of(definitionId),
                tenantId,
                definitionId,
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                List.of(node),
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());

        PostgresReactiveTestSupport.awaitInContext(
                () -> workflowDefinitionRepository.save(definition, tenantId));

        WorkflowRun run = WorkflowRun.create(tenantId, definition, Map.of());
        run.start();
        run.reserveNodeForDispatch(NODE_ID);
        run.failNode(NODE_ID, 1, new ErrorInfo(
                "TEST_RETRYABLE_FAILURE",
                "Synthetic retry recovery integration failure",
                "",
                Map.of("source", "postgres-retry-recovery-test")));
        run.getNodeExecution(NODE_ID).setRetryAt(retryAt);
        assertEquals(2, run.getNodeExecution(NODE_ID).getAttempt());
        PostgresReactiveTestSupport.awaitInContext(() -> workflowRunRepository.persist(run));
        return run.getId();
    }

    private void assertPersistedRetry(TenantId tenantId, WorkflowRunId runId, Instant expectedRetryAt) {
        WorkflowRun restored = PostgresReactiveTestSupport.awaitInContext(
                () -> workflowRunRepository.findById(runId, tenantId));
        assertNotNull(restored);
        assertEquals(2, restored.getNodeExecution(NODE_ID).getAttempt());
        assertEquals(expectedRetryAt, restored.getNodeExecution(NODE_ID).getRetryAt());
    }

    private void insertWakeup(WorkflowRunId runId, TenantId tenantId) {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                INSERT INTO workflow_run_wakeup_outbox
                    (wakeup_key, intent_id, run_id, tenant_id, reason, event_payload)
                VALUES ($1, $2, $3, $4, 'node-failed', '{}'::jsonb)
                """)
                .execute(Tuple.of(
                        tenantId.value() + ":" + runId.value(),
                        UUID.randomUUID().toString(),
                        runId.value(),
                        tenantId.value()))
                );
    }

    private void acknowledgeWakeups() {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("DELETE FROM workflow_run_wakeup_outbox").execute());
    }

    private long scalarLong(String sql) {
        return PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query(sql).execute()).iterator().next().getLong(0);
    }

    private WorkflowRecoveryService newRecoveryService() {
        WorkflowRecoveryService service = new WorkflowRecoveryService();
        service.runRepository = PostgresWorkflowRunRepositoryTestFactory.newInstance(
                pgPool, objectMapper, workflowDefinitionRepository);
        service.retryManager = retryManager;
        service.analyzer = new WorkflowRecoveryAnalyzer();
        service.meterRegistry = Metrics.globalRegistry;
        service.enabled = true;
        service.pageSize = 10;
        service.maxConcurrentRuns = 2;
        service.maxScanRuns = 100;
        service.timeoutGrace = Duration.ZERO;
        service.replayConsistencyMode = "disabled";
        service.distributedLeaseEnabled = false;
        return service;
    }
}
