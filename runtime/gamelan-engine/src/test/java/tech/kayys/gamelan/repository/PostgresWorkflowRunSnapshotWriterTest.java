package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.smallrye.mutiny.Uni;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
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
        assertEquals("demo", assertInstanceOf(JsonObject.class, tuple.getValue(4)).getString("account"));
        assertEquals(new JsonObject(), tuple.getValue(5));
        assertEquals(0L, tuple.getLong(12));
    }

    @Test
    void jsonColumnsAreBoundAsJsonDocumentsNotAsJsonStrings() {
        WorkflowRunEntity snapshot = snapshot();
        snapshot.setContextVariables(Map.of(
                "account", "demo",
                "nested", Map.of("count", 2, "tags", List.of("a", "b"))));

        Tuple tuple = writeAndCaptureParameters(snapshot);

        // A String bound to a jsonb parameter would be stored as a quoted JSON scalar and
        // `node_executions -> 'node-1'` style lookups would then return NULL.
        JsonObject context = assertInstanceOf(JsonObject.class, tuple.getValue(4));
        assertEquals("demo", context.getString("account"));
        JsonObject nested = context.getJsonObject("nested");
        assertEquals(2, nested.getInteger("count"));
        assertEquals(new JsonArray().add("a").add("b"), nested.getJsonArray("tags"));

        assertEquals(new JsonObject(), assertInstanceOf(JsonObject.class, tuple.getValue(5)));
        assertEquals(new JsonArray().add("start").add("node-1"),
                assertInstanceOf(JsonArray.class, tuple.getValue(6)));
        assertEquals(new JsonObject(), assertInstanceOf(JsonObject.class, tuple.getValue(8)));
    }

    @Test
    void absentOptionalColumnsAreBoundAsNull() {
        Tuple tuple = writeAndCaptureParameters(snapshot());

        assertNull(tuple.getValue(7), "suspension_info");
        assertNull(tuple.getValue(9), "compensation_state");
        assertNull(tuple.getValue(10), "started_at");
        assertNull(tuple.getValue(11), "completed_at");
    }

    @Test
    void timestampsAreBoundAsOffsetDateTimeBecauseTheClientRejectsInstant() {
        Instant started = Instant.parse("2026-12-26T01:02:03Z");
        Instant completed = Instant.parse("2026-12-26T01:05:06Z");
        WorkflowRunEntity snapshot = snapshot();
        snapshot.setStartedAt(started);
        snapshot.setCompletedAt(completed);

        Tuple tuple = writeAndCaptureParameters(snapshot);

        assertEquals(OffsetDateTime.ofInstant(started, ZoneOffset.UTC),
                assertInstanceOf(OffsetDateTime.class, tuple.getValue(10)));
        assertEquals(OffsetDateTime.ofInstant(completed, ZoneOffset.UTC),
                assertInstanceOf(OffsetDateTime.class, tuple.getValue(11)));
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

    private Tuple writeAndCaptureParameters(WorkflowRunEntity snapshot) {
        writer.update(client, snapshot, 7).await().indefinitely();
        ArgumentCaptor<Tuple> parameters = ArgumentCaptor.forClass(Tuple.class);
        verify(preparedQuery).execute(parameters.capture());
        return parameters.getValue();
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
