package tech.kayys.gamelan.engine.repository;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;

import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;

/**
 * Transport-neutral codec for opaque workflow-run query cursors.
 *
 * <p>Tokens are versioned and bound to the definition/status filters. Tenant
 * identity is deliberately excluded and must be resolved and authorized by
 * each transport on every request. This encoding is an opaque continuation
 * token, not an authorization credential or tamper-proof signature.</p>
 */
public final class WorkflowRunQueryCursorCodec {

    private static final int VERSION = 1;
    private static final int MAX_TOKEN_LENGTH = 4096;

    private WorkflowRunQueryCursorCodec() {
    }

    public static String encode(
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
            String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.toByteArray());
            if (token.length() > MAX_TOKEN_LENGTH) {
                throw new IllegalArgumentException("Workflow-run cursor exceeds the maximum token length");
            }
            return token;
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to encode workflow-run cursor", exception);
        }
    }

    public static WorkflowRunQueryCursor decode(
            String token,
            WorkflowDefinitionId expectedDefinitionId,
            RunStatus expectedStatus) {
        if (token == null || token.isBlank() || token.length() > MAX_TOKEN_LENGTH) {
            throw new IllegalArgumentException("Invalid workflow-run cursor");
        }
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(token);
            try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
                int version = input.readUnsignedByte();
                if (version != VERSION) {
                    throw new IllegalArgumentException("Unsupported workflow-run cursor version");
                }
                Instant createdAt = Instant.ofEpochSecond(input.readLong(), input.readInt());
                String runId = input.readUTF();
                String definitionId = input.readUTF();
                String status = input.readUTF();
                if (input.available() != 0) {
                    throw new IllegalArgumentException("Malformed workflow-run cursor");
                }
                String expectedDefinition = expectedDefinitionId == null ? "" : expectedDefinitionId.value();
                String expectedStatusValue = expectedStatus == null ? "" : expectedStatus.name();
                if (!definitionId.equals(expectedDefinition) || !status.equals(expectedStatusValue)) {
                    throw new IllegalArgumentException(
                            "Workflow-run cursor does not match the supplied filters");
                }
                return new WorkflowRunQueryCursor(createdAt, runId);
            }
        } catch (IllegalArgumentException exception) {
            throw exception;
        } catch (IOException | DateTimeException exception) {
            throw new IllegalArgumentException("Malformed workflow-run cursor", exception);
        }
    }
}
