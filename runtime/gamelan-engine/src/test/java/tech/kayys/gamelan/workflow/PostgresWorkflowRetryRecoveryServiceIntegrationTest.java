package tech.kayys.gamelan.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.Metrics;
import io.quarkus.test.InjectMock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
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
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.repository.PostgresReactiveTestSupport;
import tech.kayys.gamelan.repository.PostgresWorkflowRunCursorQueryTestResource;
import tech.kayys.gamelan.scheduler.RetryManager;

@QuarkusTest
@TestProfile(tech.kayys.gamelan.repository.PostgresWorkflowRunRepositoryTestProfile.class)
@QuarkusTestResource(value = PostgresWorkflowRunCursorQueryTestResource.class, restrictToAnnotatedClass = true)
class PostgresWorkflowRetryRecoveryServiceIntegrationTest {

    private static final String TENANT_ID = "retry-service-tenant";
    private static final String RUN_ID = "retry-service-run";
    private static final String DEFINITION_ID = "retry-service-definition";
    private static final String NODE_ID = "retry-service-node";

    @Inject
    WorkflowRunRepository workflowRunRepository;

    // Built per test rather than injected: WorkflowRecoveryService is @ApplicationScoped, so an
    // injected reference is a client proxy and writing its fields (enabled, retryManager) would
    // never reach the real bean, which stays disabled in this profile. A private instance also
    // keeps the scheduled sweep out of the test.
    private WorkflowRecoveryService recoveryService;

    @Inject
    Pool pgPool;

    @InjectMock
    WorkflowDefinitionRepository definitionRepository;

    private final RetryManager retryManager = mock(RetryManager.class);
    private WorkflowDefinition definition;
    private Instant retryAt;

    @BeforeEach
    void resetDatabaseAndRecoveryService() {
        NodeDefinition node = new NodeDefinition(
                NodeId.of(NODE_ID),
                "retry service node",
                NodeType.TASK,
                "local",
                Map.of(),
                List.of(),
                List.of(),
                RetryPolicy.DEFAULT,
                Duration.ZERO,
                false);
        definition = new WorkflowDefinition(
                WorkflowDefinitionId.of(DEFINITION_ID),
                TenantId.of(TENANT_ID),
                "retry service workflow",
                "1.0.0",
                null,
                WorkflowMode.FLOW,
                List.of(node),
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());
        when(definitionRepository.findByIdIncludingInactive(
                eq(definition.id()), eq(definition.tenantId())))
                .thenReturn(Uni.createFrom().item(definition));

        retryAt = Instant.now().plusSeconds(90);
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("TRUNCATE TABLE workflow_runs").execute());
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                INSERT INTO workflow_runs
                    (run_id, tenant_id, definition_id, definition_version, status,
                     context_variables, node_executions, execution_path,
                     created_at, started_at, last_updated_at, version, event_sequence)
                VALUES ($1, $2, $3, '1.0.0', 'RUNNING',
                        '{}'::jsonb,
                        jsonb_build_object(
                            $4,
                            jsonb_build_object(
                                'nodeId', $4,
                                'status', 'RETRYING',
                                'attempt', 2,
                                'retryAt', $5::text,
                                'output', '{}'::jsonb
                            )
                        ),
                        '[]'::jsonb, NOW(), NOW(), NOW(), 0, 0)
                """)
                .execute(Tuple.of(RUN_ID, TENANT_ID, DEFINITION_ID, NODE_ID, retryAt.toString()))
                );

        when(retryManager.scheduleRetry(
                eq(WorkflowRunId.of(RUN_ID)),
                eq(TenantId.of(TENANT_ID)),
                eq(NodeId.of(NODE_ID)),
                eq(2),
                any(Duration.class)))
                .thenReturn(Uni.createFrom().voidItem());

        // Keep this test focused on the PostgreSQL snapshot -> recovery -> retry
        // scheduling path; event replay consistency has its own contract tests.
        recoveryService = newRecoveryService();
    }

    private WorkflowRecoveryService newRecoveryService() {
        WorkflowRecoveryService service = new WorkflowRecoveryService();
        service.runRepository = workflowRunRepository;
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

    @Test
    void recoverActiveRunsSchedulesRetryReloadedFromPostgresWithoutOutbox() {
        WorkflowRecoveryService.RecoverySweepResult result =
                PostgresReactiveTestSupport.awaitInContext(() -> recoveryService.recoverActiveRuns());

        assertEquals(1, result.scannedRuns());
        assertEquals(1, result.retryWakeups());
        assertEquals(0, result.dueRetries());

        verify(retryManager).scheduleRetry(
                eq(WorkflowRunId.of(RUN_ID)),
                eq(TenantId.of(TENANT_ID)),
                eq(NodeId.of(NODE_ID)),
                eq(2),
                any(Duration.class));
    }

    @Test
    void repeatedRecoverySchedulesSameRetryIdentityForIdempotentRetryManager() {
        PostgresReactiveTestSupport.awaitInContext(() -> recoveryService.recoverActiveRuns());
        PostgresReactiveTestSupport.awaitInContext(() -> recoveryService.recoverActiveRuns());

        // Recovery is intentionally at-least-once. The durable retry identity is
        // run + tenant + node + attempt; RetryManager implementations must coalesce it.
        verify(retryManager, times(2)).scheduleRetry(
                eq(WorkflowRunId.of(RUN_ID)),
                eq(TenantId.of(TENANT_ID)),
                eq(NodeId.of(NODE_ID)),
                eq(2),
                any(Duration.class));
    }
}
