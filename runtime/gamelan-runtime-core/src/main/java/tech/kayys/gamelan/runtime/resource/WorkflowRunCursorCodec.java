package tech.kayys.gamelan.runtime.resource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.time.DateTimeException;
import java.util.Base64;
import java.util.Objects;

import jakarta.ws.rs.BadRequestException;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;

/**
 * Versioned, URL-safe cursor codec for the workflow-run REST query.
 *
 * <p>The token binds the keyset position to the definition/status filters.
 * Tenant identity is intentionally not encoded: it is always resolved from
 * the authenticated request context by the resource.</p>
 */
final class WorkflowRunCursorCodec {

    private static final int VERSION = 1;
    private static final int MAX_TOKEN_LENGTH = 4096;

    private WorkflowRunCursorCodec() {
    }

    static String encode(
            WorkflowRunQueryCursor cursor,
            WorkflowDefinitionId definitionId,
            RunStatus status) {
        Objects.requireNonNull(cursor, "cursor cannot be null");
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream output = new DataOutputStream(bytes)) {
                output.writeByte(VERSION);
                output.writeLong(cursor.afterCreatedAt().getEpochSecond());
                output.writeInt(cursor.afterCreatedAt().getNano());
                output.writeUTF(cursor.afterRunId());
                output.writeUTF(definitionId == null ? "" : definitionId.value());
                output.writeUTF(status == null ? "" : status.name());
            }
            return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.toByteArray());
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to encode workflow-run cursor", exception);
        }
    }

    static WorkflowRunQueryCursor decode(
            String token,
            WorkflowDefinitionId expectedDefinitionId,
            RunStatus expectedStatus) {
        if (token == null || token.isBlank() || token.length() > MAX_TOKEN_LENGTH) {
            throw new BadRequestException("Invalid workflow-run cursor");
        }
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(token);
            try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
                int version = input.readUnsignedByte();
                if (version != VERSION) {
                    throw new BadRequestException("Unsupported workflow-run cursor version");
                }
                Instant createdAt = Instant.ofEpochSecond(input.readLong(), input.readInt());
                String runId = input.readUTF();
                String definitionId = input.readUTF();
                String status = input.readUTF();
                if (input.available() != 0) {
                    throw new BadRequestException("Malformed workflow-run cursor");
                }
                String expectedDefinition = expectedDefinitionId == null ? "" : expectedDefinitionId.value();
                String expectedStatusValue = expectedStatus == null ? "" : expectedStatus.name();
                if (!definitionId.equals(expectedDefinition) || !status.equals(expectedStatusValue)) {
                    throw new BadRequestException("Workflow-run cursor does not match the supplied filters");
                }
                return new WorkflowRunQueryCursor(createdAt, runId);
            }
        } catch (IllegalArgumentException | IOException | DateTimeException exception) {
            throw new BadRequestException("Malformed workflow-run cursor", exception);
        }
    }
}
