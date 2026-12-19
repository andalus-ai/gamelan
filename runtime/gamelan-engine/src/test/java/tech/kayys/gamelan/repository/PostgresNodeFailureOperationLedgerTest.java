package tech.kayys.gamelan.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.PreparedQuery;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlClient;
import io.vertx.mutiny.sqlclient.Tuple;
import io.vertx.core.json.JsonObject;

class PostgresNodeFailureOperationLedgerTest {

    private static final String FINGERPRINT = "a".repeat(64);

    private SqlClient client;

    @SuppressWarnings("rawtypes")
    private PreparedQuery preparedQuery;

    private PostgresNodeFailureOperationLedger ledger;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        client = mock(SqlClient.class);
        preparedQuery = mock(PreparedQuery.class);
        when(client.preparedQuery(anyString())).thenReturn(preparedQuery);
        RowSet<io.vertx.mutiny.sqlclient.Row> inserted = rowSetWithCount(1);
        when(preparedQuery.execute(any(Tuple.class))).thenReturn(Uni.createFrom().item(inserted));

        ledger = new PostgresNodeFailureOperationLedger();
        ledger.objectMapper = new ObjectMapper().findAndRegisterModules();
    }

    @Test
    void insertPersistsTerminalOutcomeThroughCallerOwnedClient() {
        var request = request();

        assertTrue(ledger.insertCompleted(client, request,
                PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED,
                java.util.Map.of("result", "applied")).await().indefinitely());

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Tuple> parameters = ArgumentCaptor.forClass(Tuple.class);
        verify(client).preparedQuery(sql.capture());
        verify(preparedQuery).execute(parameters.capture());

        assertTrue(sql.getValue().contains("ON CONFLICT (tenant_id, run_id, idempotency_key) DO NOTHING"));
        assertFalse(sql.getValue().contains("DO UPDATE"));
        Tuple tuple = parameters.getValue();
        assertEquals("tenant-1", tuple.getString(0));
        assertEquals("run-1", tuple.getString(1));
        assertEquals("failure-1", tuple.getString(2));
        assertEquals("node-1", tuple.getString(3));
        assertEquals(2, tuple.getInteger(4));
        assertEquals(FINGERPRINT, tuple.getString(5));
        assertEquals("APPLIED", tuple.getString(6));
        assertEquals(new JsonObject().put("result", "applied"), tuple.getValue(7));
        verify(client, times(1)).preparedQuery(anyString());
    }

    @Test
    void exactRequestIsRecognizedAsDuplicate() {
        var stored = new PostgresNodeFailureOperationLedger.StoredOperation(
                "node-1", 2, FINGERPRINT,
                PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED,
                ledger.objectMapper.createObjectNode().put("result", "applied"));

        assertEquals(PostgresNodeFailureOperationLedger.StoredOperationComparison.EXACT_DUPLICATE,
                ledger.compare(request(), stored));
    }

    @Test
    void changedFingerprintOrTargetIsAKeyReuseConflict() {
        var stored = new PostgresNodeFailureOperationLedger.StoredOperation(
                "node-1", 2, FINGERPRINT,
                PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED,
                ledger.objectMapper.createObjectNode());

        var changedFingerprint = new PostgresNodeFailureOperationLedger.OperationRequest(
                request().key(), "node-1", 2, "b".repeat(64));
        var changedTarget = new PostgresNodeFailureOperationLedger.OperationRequest(
                request().key(), "node-2", 2, FINGERPRINT);
        var changedAttempt = new PostgresNodeFailureOperationLedger.OperationRequest(
                request().key(), "node-1", 3, FINGERPRINT);

        assertEquals(PostgresNodeFailureOperationLedger.StoredOperationComparison.KEY_REUSE_CONFLICT,
                ledger.compare(changedFingerprint, stored));
        assertEquals(PostgresNodeFailureOperationLedger.StoredOperationComparison.KEY_REUSE_CONFLICT,
                ledger.compare(changedTarget, stored));
        assertEquals(PostgresNodeFailureOperationLedger.StoredOperationComparison.KEY_REUSE_CONFLICT,
                ledger.compare(changedAttempt, stored));
    }

    @Test
    void invalidFingerprintIsRejectedBeforeDatabaseAccess() {
        var invalid = new PostgresNodeFailureOperationLedger.OperationRequest(
                request().key(), "node-1", 2, "not-a-digest");

        assertThrows(IllegalArgumentException.class,
                () -> ledger.insertCompleted(client, invalid,
                        PostgresNodeFailureOperationLedger.OutcomeStatus.APPLIED,
                        java.util.Map.of()).await().indefinitely());
    }

    private PostgresNodeFailureOperationLedger.OperationRequest request() {
        return new PostgresNodeFailureOperationLedger.OperationRequest(
                new PostgresNodeFailureOperationLedger.OperationKey("tenant-1", "run-1", "failure-1"),
                "node-1", 2, FINGERPRINT);
    }

    @SuppressWarnings("unchecked")
    private RowSet<io.vertx.mutiny.sqlclient.Row> rowSetWithCount(int count) {
        RowSet<io.vertx.mutiny.sqlclient.Row> rows = mock(RowSet.class);
        when(rows.rowCount()).thenReturn(count);
        return rows;
    }
}
