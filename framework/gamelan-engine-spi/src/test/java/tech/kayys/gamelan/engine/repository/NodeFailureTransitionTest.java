package tech.kayys.gamelan.engine.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.error.ErrorInfo;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class NodeFailureTransitionTest {

    @Test
    void acceptsValidTransitionAndPreservesOpaqueKey() {
        NodeFailureTransition transition = new NodeFailureTransition(
                TenantId.of("tenant-a"),
                WorkflowRunId.of("run-1"),
                NodeId.of("node-1"),
                2,
                " wayang-wait:opaque-token:fail ",
                new ErrorInfo("TIMEOUT", "wait expired", null, Map.of("source", "wait")),
                "WAIT_TIMEOUT");

        assertEquals(2, transition.attempt());
        assertEquals(" wayang-wait:opaque-token:fail ", transition.idempotencyKey());
        assertEquals("WAIT_TIMEOUT", transition.wakeupReason());
    }

    @Test
    void rejectsMissingIdentityAndInvalidAttempt() {
        ErrorInfo error = new ErrorInfo("FAILED", "failed", null, Map.of());

        assertThrows(NullPointerException.class, () -> new NodeFailureTransition(
                null, WorkflowRunId.of("run-1"), NodeId.of("node-1"), 1, "key", error, "failure"));
        assertThrows(IllegalArgumentException.class, () -> new NodeFailureTransition(
                TenantId.of("tenant-a"), WorkflowRunId.of("run-1"), NodeId.of("node-1"),
                0, "key", error, "failure"));
        assertThrows(IllegalArgumentException.class, () -> new NodeFailureTransition(
                TenantId.of("tenant-a"), WorkflowRunId.of("run-1"), NodeId.of("node-1"),
                1, "  ", error, "failure"));
        assertThrows(IllegalArgumentException.class, () -> new NodeFailureTransition(
                TenantId.of("tenant-a"), WorkflowRunId.of("run-1"), NodeId.of("node-1"),
                1, "key", error, " "));
        assertThrows(NullPointerException.class, () -> new NodeFailureTransition(
                TenantId.of("tenant-a"), WorkflowRunId.of("run-1"), NodeId.of("node-1"),
                1, "key", null, "failure"));
    }
}
