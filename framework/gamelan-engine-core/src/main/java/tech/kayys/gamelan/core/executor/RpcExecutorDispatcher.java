package tech.kayys.gamelan.core.executor;

import java.util.Objects;
import java.util.concurrent.CompletionStage;

import tech.kayys.gamelan.engine.executor.ExecutorClient;
import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;
import tech.kayys.gamelan.engine.executor.ExecutorDispatcher;
import tech.kayys.gamelan.engine.node.NodeContext;
import tech.kayys.gamelan.engine.node.NodeExecutionContext;
import tech.kayys.gamelan.engine.node.NodeResult;

/**
 * Portable RPC-backed executor dispatcher.
 *
 * <p>Runtime hosts are responsible for constructing and registering this
 * dispatcher. Keeping dependency injection out of this class allows it to be
 * used by embedded and non-CDI hosts.</p>
 */
public final class RpcExecutorDispatcher implements ExecutorDispatcher {

    private final ExecutorClientFactory clientFactory;

    public RpcExecutorDispatcher(ExecutorClientFactory clientFactory) {
        this.clientFactory = Objects.requireNonNull(clientFactory, "clientFactory cannot be null");
    }

    @Override
    public CompletionStage<NodeResult> dispatch(NodeContext node, NodeExecutionContext ctx) {
        ExecutorClient client = clientFactory.forNodeType(node.nodeType());
        return ctx.requestContextSnapshot()
                .map(snapshot -> client.execute(node, ctx.workflow().variables(), snapshot))
                .orElseGet(() -> client.execute(node, ctx.workflow().variables()));
    }
}
