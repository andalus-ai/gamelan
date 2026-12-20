package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.PreparedQuery;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlClient;
import io.vertx.mutiny.sqlclient.Tuple;
import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.run.RunStatus;

class PostgresWorkflowRunSnapshotWriterTest {

    private SqlClient client;

    @SuppressWarnings("rawtypes")
    private PreparedQuery preparedQuery;

    private PostgresWorkflowRunSnapshotWriter writer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        client = mock(SqlClient.class);
        preparedQuery = mock(PreparedQuery.class);
        when(client.preparedQuery(anyString())).thenReturn(preparedQuery);
        // build the row set first: creating a mock inside the thenReturn argument opens a second stubbing while this one is unfinished
        RowSet<io.vertx.mutiny.sqlclient.Row> updatedOneRow = rowSetWithRowCount(1);
        when(preparedQuery.execute(any(Tuple.class)))
                .thenReturn(Uni.createFrom().item(updatedOneRow));

        writer = new PostgresWorkflowRunSnapshotWriter();
        writer.objectMapper = new ObjectMapper().findAndRegisterModules();
    }

    @Test
    void updateUsesTenantAndExpectedVersionAndLeavesUnownedColumnsUntouched() {
        WorkflowRunEntity snapshot = snapshot();

        assertEquals(
                PostgresWorkflowRunSnapshotWriter.SnapshotWriteResult.UPDATED,
                writer.update(client, snapshot, 7).await().indefinitely());

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tuple> parameters = ArgumentCaptor.forClass(Tuple.class);
        verify(client).preparedQuery(sql.capture());
        verify(preparedQuery).execute(parameters.capture());

        String statement = sql.getValue();
        assertTrue(statement.contains("WHERE run_id = $1"));
        assertTrue(statement.contains("AND tenant_id = $2"));
        assertTrue(statement.contains("AND version = $3"));
        assertTrue(statement.contains("event_sequence = $13"));
        assertTrue(statement.contains("RETURNING version"));
        assertTrue(statement.contains("context_variables = $5::jsonb"));
        assertTrue(statement.contains("node_executions = $6::jsonb"));
        assertTrue(!statement.contains("metadata ="));
        assertTrue(!statement.contains("labels ="));
        assertTrue(!statement.contains("parent_run_id ="));

        Tuple tuple = parameters.getValue();
        assertEquals("run-1", tuple.getString(0));
        assertEquals("tenant-1", tuple.getString(1));
        assertEquals(7L, tuple.getLong(2));
        assertEquals("RUNNING", tuple.getString(3));
        assertTrue(tuple.getString(4).contains("\"account\":\"demo\""));
        assertEquals("{}", tuple.getString(5));
        assertEquals(0L, tuple.getLong(12));
    }

    @Test
    void updateReturnsStaleWhenTenantRunOrVersionDoesNotMatch() {
        RowSet<io.vertx.mutiny.sqlclient.Row> noUpdatedRows = rowSetWithRowCount(0);
        doReturn(Uni.createFrom().item(noUpdatedRows))
                .when(preparedQuery).execute(any(Tuple.class));

        assertEquals(
                PostgresWorkflowRunSnapshotWriter.SnapshotWriteResult.STALE_OR_MISSING,
                writer.update(client, snapshot(), 8).await().indefinitely());
    }

    @Test
    void updateDoesNotOpenOrOwnATransaction() {
        writer.update(client, snapshot(), 7).await().indefinitely();

        verify(client, times(1)).preparedQuery(anyString());
    }

    private WorkflowRunEntity snapshot() {
        WorkflowRunEntity snapshot = new WorkflowRunEntity();
        snapshot.setRunId("run-1");
        snapshot.setTenantId("tenant-1");
        snapshot.setStatus(RunStatus.RUNNING);
        snapshot.setEventSequence(0L);
        snapshot.setContextVariables(Map.of("account", "demo"));
        snapshot.setNodeExecutions(Map.of());
        snapshot.setExecutionPath(java.util.List.of("start", "node-1"));
        snapshot.setPendingSignals(Map.of());
        return snapshot;
    }

    @SuppressWarnings("unchecked")
    private RowSet<io.vertx.mutiny.sqlclient.Row> rowSetWithRowCount(int count) {
        RowSet<io.vertx.mutiny.sqlclient.Row> rows = mock(RowSet.class);
        when(rows.rowCount()).thenReturn(count);
        return rows;
    }
}
