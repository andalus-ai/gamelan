package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import jakarta.inject.Inject;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.quarkus.test.InjectMock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Tuple;
import tech.kayys.gamelan.engine.repository.WorkflowDefinitionRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryPage;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunCursorQueryContract;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;

@QuarkusTest
@io.quarkus.test.junit.TestProfile(PostgresWorkflowRunRepositoryTestProfile.class)
@QuarkusTestResource(value = PostgresWorkflowRunCursorQueryTestResource.class, restrictToAnnotatedClass = true)
@Execution(ExecutionMode.SAME_THREAD)
class PostgresWorkflowRunCursorQueryIntegrationTest {

    private static final String TENANT_ID = WorkflowRunCursorQueryContract.CURSOR_QUERY_TENANT.value();
    private static final String OTHER_TENANT_ID = WorkflowRunCursorQueryContract.CURSOR_QUERY_OTHER_TENANT.value();
    private static final String DEFINITION_ID = "cursor-contract-definition";
    private static final Instant SHARED_CREATED_AT = Instant.parse("2026-01-02T03:04:05.123456Z");

    @Inject
    PostgresWorkflowRunRepository repository;

    @Inject
    Pool pgPool;

    @InjectMock
    WorkflowDefinitionRepository definitionRepository;

    private WorkflowDefinition definition;

    @BeforeEach
    void resetDatabase() {
        definition = WorkflowRunCursorQueryContract.cursorQueryDefinition();
        when(definitionRepository.findByIdIncludingInactive(any(), any()))
                .thenReturn(Uni.createFrom().item(definition));
        // Each tenant owns its copy of the definition; a run is never materialised against another
        // tenant's definition (WorkflowRunEntityMapper.toDomain rejects that), so the other tenant's
        // run needs a definition of its own to be loadable at all.
        when(definitionRepository.findByIdIncludingInactive(any(),
                eq(WorkflowRunCursorQueryContract.CURSOR_QUERY_OTHER_TENANT)))
                .thenReturn(Uni.createFrom().item(WorkflowRunCursorQueryContract
                        .cursorQueryDefinition(WorkflowRunCursorQueryContract.CURSOR_QUERY_OTHER_TENANT)));

        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.query("TRUNCATE TABLE workflow_runs").execute());
        insertRun("cursor-run-a", TENANT_ID, "RUNNING", SHARED_CREATED_AT);
        insertRun("cursor-run-b", TENANT_ID, "RUNNING", SHARED_CREATED_AT);
        insertRun("cursor-run-c", TENANT_ID, "RUNNING", SHARED_CREATED_AT);
        insertRun("cursor-run-not-running", TENANT_ID, "CREATED", SHARED_CREATED_AT);
        insertRun("cursor-run-other-tenant", OTHER_TENANT_ID, "RUNNING", SHARED_CREATED_AT);
    }

    @Test
    void queryCursorUsesRunIdAsTieBreakerAcrossPostgresPages() {
        List<WorkflowRun> actual = new ArrayList<>();
        WorkflowRunQueryCursor cursor = null;
        boolean hasMore;

        do {
            WorkflowRunQueryCursor currentCursor = cursor;
            WorkflowRunQueryPage page = PostgresReactiveTestSupport.awaitInContext(() -> repository.query(
                    TenantId.of(TENANT_ID),
                    definition.id(),
                    RunStatus.RUNNING,
                    currentCursor,
                    1));

            assertEquals(1, page.runs().size());
            actual.addAll(page.runs());
            hasMore = page.hasMore();
            if (hasMore) {
                assertNotNull(page.nextCursor());
                cursor = page.nextCursor();
            } else {
                assertNull(page.nextCursor());
            }
        } while (hasMore);

        assertEquals(List.of("cursor-run-c", "cursor-run-b", "cursor-run-a"),
                actual.stream().map(run -> run.getId().value()).toList());
        assertEquals(3, actual.stream().map(WorkflowRun::getId).distinct().count());
    }

    @Test
    void queryCursorAppliesTenantAndStatusFiltersInPostgres() {
        WorkflowRunQueryPage tenantPage = PostgresReactiveTestSupport.awaitInContext(() -> repository.query(
                TenantId.of(TENANT_ID), definition.id(), RunStatus.RUNNING, null, 10)
                );
        WorkflowRunQueryPage otherTenantPage = PostgresReactiveTestSupport.awaitInContext(() -> repository.query(
                TenantId.of(OTHER_TENANT_ID), definition.id(), RunStatus.RUNNING, null, 10)
                );

        assertEquals(List.of("cursor-run-c", "cursor-run-b", "cursor-run-a"),
                tenantPage.runs().stream().map(run -> run.getId().value()).toList());
        // the other tenant sees exactly its own run, never this tenant's
        assertEquals(List.of("cursor-run-other-tenant"),
                otherTenantPage.runs().stream().map(run -> run.getId().value()).toList());
    }

    private void insertRun(String runId, String tenantId, String status, Instant createdAt) {
        PostgresReactiveTestSupport.awaitInContext(() -> pgPool.preparedQuery("""
                INSERT INTO workflow_runs
                    (run_id, tenant_id, definition_id, definition_version, status,
                     context_variables, node_executions, execution_path,
                     created_at, last_updated_at, version)
                VALUES ($1, $2, $3, '1.0.0', $4, '{}'::jsonb, '{}'::jsonb,
                        '[]'::jsonb, $5, $5, 0)
                """)
                .execute(Tuple.of(runId, tenantId, DEFINITION_ID, status, OffsetDateTime.ofInstant(createdAt, ZoneOffset.UTC)))
                );
    }
}
