package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.quarkus.test.InjectMock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.repository.WorkflowDefinitionRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunRecoveryCursor;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;

@QuarkusTest
@io.quarkus.test.junit.TestProfile(PostgresWorkflowRunRepositoryTestProfile.class)
@QuarkusTestResource(value = PostgresWorkflowRunCursorQueryTestResource.class, restrictToAnnotatedClass = true)
class PostgresWorkflowRetryRecoveryIntegrationTest {

    private static final String TENANT_ID = "retry-recovery-tenant";
    private static final String RUN_ID = "retry-recovery-run";
    private static final String DEFINITION_ID = "retry-recovery-definition";
    private static final String NODE_ID = "retry-node";
    private static final Instant RETRY_AT = Instant.parse("2026-12-21T12:00:00Z");

    @Inject
    PostgresWorkflowRunRepository repository;

    @Inject
    Pool pgPool;

    @InjectMock
    WorkflowDefinitionRepository definitionRepository;

    private WorkflowDefinition definition;

    @BeforeEach
    void resetDatabase() {
        NodeDefinition node = new NodeDefinition(
                NodeId.of(NODE_ID),
                "retry node",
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
                "retry recovery workflow",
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

        pgPool.query("TRUNCATE TABLE workflow_runs").execute().await().indefinitely();
        pgPool.preparedQuery("""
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
                .execute(Tuple.of(RUN_ID, TENANT_ID, DEFINITION_ID, NODE_ID, RETRY_AT.toString()))
                .await().indefinitely();
    }

    @Test
    void recoveryScanReloadsRetryDeadlineFromPostgresSnapshotWithoutOutbox() {
        var page = PostgresReactiveTestSupport.awaitInContext(
                () -> repository.scanActiveRunsForRecovery(WorkflowRunRecoveryCursor.start(), 10));

        assertEquals(1, page.runs().size());
        WorkflowRun reloaded = page.runs().getFirst();
        assertEquals(RUN_ID, reloaded.getId().value());
        assertEquals(TENANT_ID, reloaded.getTenantId().value());
        var execution = reloaded.getAllNodeExecutions().get(NodeId.of(NODE_ID));
        assertNotNull(execution);
        assertEquals("RETRYING", execution.getStatus().name());
        assertEquals(2, execution.getAttempt());
        assertEquals(RETRY_AT, execution.getRetryAt(),
                "the recovery scan must reconstruct the retry deadline from the persisted JSONB snapshot");

        var plan = new tech.kayys.gamelan.workflow.WorkflowRecoveryAnalyzer()
                .analyze(reloaded, RETRY_AT.minusSeconds(30), Duration.ZERO);
        assertEquals(1, plan.retryWakeups().size(),
                "the analyzer must classify the reloaded future retry as a retry wake-up");
        assertEquals(NodeId.of(NODE_ID), plan.retryWakeups().getFirst().nodeId());
        assertEquals(2, plan.retryWakeups().getFirst().attempt());
        assertEquals(RETRY_AT, plan.retryWakeups().getFirst().retryAt());
    }
}
