package tech.kayys.gamelan.runtime.resource;

import jakarta.ws.rs.BadRequestException;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursorCodec;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;

/**
 * @deprecated REST callers should use the transport-neutral SPI codec.
 * Retained temporarily for source compatibility with existing runtime tests.
 */
@Deprecated(forRemoval = false)
final class WorkflowRunCursorCodec {

    private WorkflowRunCursorCodec() {
    }

    static String encode(
            WorkflowRunQueryCursor cursor,
            WorkflowDefinitionId definitionId,
            RunStatus status) {
        return WorkflowRunQueryCursorCodec.encode(cursor, definitionId, status);
    }

    static WorkflowRunQueryCursor decode(
            String token,
            WorkflowDefinitionId definitionId,
            RunStatus status) {
        try {
            return WorkflowRunQueryCursorCodec.decode(token, definitionId, status);
        } catch (IllegalArgumentException exception) {
            throw new BadRequestException(exception.getMessage(), exception);
        }
    }
}
