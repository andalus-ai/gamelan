package tech.kayys.gamelan.engine.executor;

import java.util.Map;
import java.util.concurrent.CompletionStage;

import tech.kayys.gamelan.engine.context.RequestContextSnapshot;
import tech.kayys.gamelan.engine.node.NodeContext;
import tech.kayys.gamelan.engine.node.NodeResult;

public interface ExecutorClient {

    String executorType(); // e.g. "http", "grpc", "python"

    CompletionStage<NodeResult> execute(
            NodeContext node,
            Map<String, Object> workflowVariables);

    /**
     * Execute with an explicit immutable identity snapshot.
     *
     * <p>The default preserves compatibility with existing executor clients.
     * Transport adapters should override this method when they can propagate
     * identity through request metadata or message headers.</p>
     */
    default CompletionStage<NodeResult> execute(
            NodeContext node,
            Map<String, Object> workflowVariables,
            RequestContextSnapshot requestContext) {
        return execute(node, workflowVariables);
    }
}
