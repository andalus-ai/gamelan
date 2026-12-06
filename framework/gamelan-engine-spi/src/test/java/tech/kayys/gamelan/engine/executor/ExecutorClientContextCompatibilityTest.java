package tech.kayys.gamelan.engine.executor;

import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.context.RequestContextSnapshot;
import tech.kayys.gamelan.engine.node.NodeContext;
import tech.kayys.gamelan.engine.node.NodeResult;

class ExecutorClientContextCompatibilityTest {

    @Test
    void snapshotOverloadDelegatesToLegacyImplementationByDefault() {
        CompletionStage<NodeResult> expected = CompletableFuture.completedFuture(NodeResult.success("ok"));
        ExecutorClient client = new ExecutorClient() {
            @Override
            public String executorType() {
                return "test";
            }

            @Override
            public CompletionStage<NodeResult> execute(
                    NodeContext node,
                    Map<String, Object> workflowVariables) {
                return expected;
            }
        };

        CompletionStage<NodeResult> actual = client.execute(
                null,
                Map.of(),
                new RequestContextSnapshot("workflow-run:run-1", null, null));

        assertSame(expected, actual);
    }
}
