package tech.kayys.gamelan.runtime.resource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;

import jakarta.ws.rs.BadRequestException;
import org.junit.jupiter.api.Test;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;

class WorkflowRunCursorCodecTest {

    @Test
    void roundTripsCursorAndBindsDefinitionAndStatusFilters() {
        WorkflowDefinitionId definitionId = new WorkflowDefinitionId("orders");
        WorkflowRunQueryCursor cursor = new WorkflowRunQueryCursor(
                Instant.parse("2026-12-18T10:15:30.123456789Z"), "run-123");

        String token = WorkflowRunCursorCodec.encode(cursor, definitionId, RunStatus.RUNNING);
        WorkflowRunQueryCursor decoded = WorkflowRunCursorCodec.decode(
                token, definitionId, RunStatus.RUNNING);

        assertEquals(cursor, decoded);
    }

    @Test
    void rejectsCursorReusedWithDifferentFilters() {
        String token = WorkflowRunCursorCodec.encode(
                new WorkflowRunQueryCursor(Instant.parse("2026-12-18T10:15:30Z"), "run-123"),
                new WorkflowDefinitionId("orders"),
                RunStatus.RUNNING);

        assertThrows(BadRequestException.class, () -> WorkflowRunCursorCodec.decode(
                token, new WorkflowDefinitionId("invoices"), RunStatus.RUNNING));
        assertThrows(BadRequestException.class, () -> WorkflowRunCursorCodec.decode(
                token, new WorkflowDefinitionId("orders"), RunStatus.COMPLETED));
    }

    @Test
    void rejectsMalformedAndUnsupportedTokens() {
        assertThrows(BadRequestException.class,
                () -> WorkflowRunCursorCodec.decode("not-a-valid-token", null, null));

        String unsupportedVersion = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString(new byte[] { 2 });
        assertThrows(BadRequestException.class,
                () -> WorkflowRunCursorCodec.decode(unsupportedVersion, null, null));
    }
}
