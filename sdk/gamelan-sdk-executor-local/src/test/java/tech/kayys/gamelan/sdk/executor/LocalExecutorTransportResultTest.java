package tech.kayys.gamelan.sdk.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.vertx.core.json.JsonObject;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.node.DefaultNodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionStatus;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;

class LocalExecutorTransportResultTest {

    @Test
    void anyResultImplementationIsWrittenAsTheEnginesRecordAndReadBackWhole() {
        WorkflowRunId run = WorkflowRunId.of("run-1");
        NodeId node = NodeId.of("node-1");
        TenantId tenant = TenantId.of("tenant-1");
        ExecutionToken token = new ExecutionToken("secret", run, tenant, node, 2, Instant.now().plusSeconds(60));
        // not a record: what the runtime hands over is a wrapper that only has these accessors and the legacy getters
        NodeExecutionResult result = mock(NodeExecutionResult.class);
        when(result.runId()).thenReturn(run);
        when(result.nodeId()).thenReturn(node);
        when(result.attempt()).thenReturn(2);
        when(result.status()).thenReturn(NodeExecutionStatus.COMPLETED);
        when(result.output()).thenReturn(Map.of("answer", 42));
        when(result.executionToken()).thenReturn(token);

        JsonObject json = LocalExecutorTransport.toJson(result);
        assertEquals("tenant-1", json.getString("tenantId"));

        JsonObject forEngine = json.copy();
        forEngine.remove("tenantId"); // what WorkflowOrchestrator.decodeNodeResult does before mapTo
        DefaultNodeExecutionResult read = forEngine.mapTo(DefaultNodeExecutionResult.class);
        assertEquals(run, read.runId());
        assertEquals(node, read.nodeId());
        assertEquals(2, read.attempt());
        assertEquals(NodeExecutionStatus.COMPLETED, read.status());
        assertEquals(42, read.output().get("answer"));
        assertEquals("secret", read.executionToken().token());
        assertNull(read.error());
    }

    @Test
    void aWaitingResultsTimeoutTravelsToTheEngineAndOtherStatusesNeverSendOne() {
        WorkflowRunId run = WorkflowRunId.of("run-1");
        NodeId node = NodeId.of("node-1");
        TenantId tenant = TenantId.of("tenant-1");
        ExecutionToken token = new ExecutionToken("secret", run, tenant, node, 1, Instant.now().plusSeconds(60));

        NodeExecutionResult waiting = mock(NodeExecutionResult.class);
        when(waiting.runId()).thenReturn(run);
        when(waiting.nodeId()).thenReturn(node);
        when(waiting.attempt()).thenReturn(1);
        when(waiting.status()).thenReturn(NodeExecutionStatus.WAITING);
        when(waiting.executionToken()).thenReturn(token);
        when(waiting.waitTimeout()).thenReturn(java.time.Duration.ofSeconds(90));

        JsonObject json = LocalExecutorTransport.toJson(waiting);
        assertEquals(90_000L, json.getLong("waitTimeoutMillis"));
        JsonObject forEngine = json.copy();
        forEngine.remove("tenantId");
        assertEquals(java.time.Duration.ofSeconds(90), forEngine.mapTo(DefaultNodeExecutionResult.class).waitTimeout());

        when(waiting.waitTimeout()).thenReturn(null);
        assertNull(LocalExecutorTransport.toJson(waiting).getLong("waitTimeoutMillis"), "no limit, nothing sent");

        NodeExecutionResult completed = mock(NodeExecutionResult.class);
        when(completed.runId()).thenReturn(run);
        when(completed.nodeId()).thenReturn(node);
        when(completed.attempt()).thenReturn(1);
        when(completed.status()).thenReturn(NodeExecutionStatus.COMPLETED);
        when(completed.executionToken()).thenReturn(token);
        when(completed.waitTimeout()).thenReturn(java.time.Duration.ofSeconds(90));
        assertNull(LocalExecutorTransport.toJson(completed).getLong("waitTimeoutMillis"), "a timeout only means something for a waiting node");
    }
}
