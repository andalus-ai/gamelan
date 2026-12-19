package tech.kayys.gamelan.engine.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.Base64;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;

class WorkflowRunQueryCursorCodecTest {

    @Test
    void roundTripsCursorAndBindsDefinitionAndStatusFilters() {
        WorkflowDefinitionId definition = new WorkflowDefinitionId("orders");
        WorkflowRunQueryCursor cursor = new WorkflowRunQueryCursor(
                Instant.parse("2026-12-18T10:15:30.123456789Z"), "run-123");

        String token = WorkflowRunQueryCursorCodec.encode(cursor, definition, RunStatus.RUNNING);

        assertEquals(cursor, WorkflowRunQueryCursorCodec.decode(token, definition, RunStatus.RUNNING));
    }

    @Test
    void rejectsDifferentFilters() {
        String token = WorkflowRunQueryCursorCodec.encode(
                new WorkflowRunQueryCursor(Instant.parse("2026-12-18T10:15:30Z"), "run-123"),
                new WorkflowDefinitionId("orders"), RunStatus.RUNNING);

        assertThrows(IllegalArgumentException.class,
                () -> WorkflowRunQueryCursorCodec.decode(token, new WorkflowDefinitionId("invoices"), RunStatus.RUNNING));
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowRunQueryCursorCodec.decode(token, new WorkflowDefinitionId("orders"), RunStatus.COMPLETED));
    }

    @Test
    void rejectsMalformedAndUnsupportedTokens() {
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowRunQueryCursorCodec.decode("not-a-valid-token", null, null));
        String unsupportedVersion = Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] { 2 });
        assertThrows(IllegalArgumentException.class,
                () -> WorkflowRunQueryCursorCodec.decode(unsupportedVersion, null, null));
    }
}
