package tech.kayys.gamelan.test.executor;

import java.time.Duration;
import java.util.Map;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import tech.kayys.gamelan.engine.node.NodeExecutionResult;
import tech.kayys.gamelan.engine.node.NodeExecutionTask;
import tech.kayys.gamelan.engine.protocol.CommunicationType;
import tech.kayys.gamelan.sdk.executor.core.AbstractWorkflowExecutor;
import tech.kayys.gamelan.sdk.executor.core.Executor;
import tech.kayys.gamelan.sdk.executor.core.SimpleNodeExecutionResult;

/**
 * Deterministic executor used by cross-process gRPC task-stream acceptance tests.
 *
 * <p>Unlike {@link TestTaskExecutor}, this fixture deliberately has no random
 * latency or failure behavior. Its output makes it possible for an end-to-end
 * test to prove that a task was executed by the remote worker process.</p>
 */
@ApplicationScoped
@Executor(
        executorType = "remote-stream-e2e",
        maxConcurrentTasks = 4,
        supportedNodeTypes = "remote-stream-e2e",
        communicationType = CommunicationType.GRPC,
        description = "Deterministic remote gRPC stream acceptance-test executor")
public class RemoteStreamE2EExecutor extends AbstractWorkflowExecutor {

    @Override
    public Uni<NodeExecutionResult> execute(NodeExecutionTask task) {
        String nodeType = extractNodeType(task);
        if (!"remote-stream-e2e".equals(nodeType)) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                    "RemoteStreamE2EExecutor cannot handle node type: " + nodeType));
        }

        Map<String, Object> output = Map.of(
                "executionLocation", "remote-worker",
                "executorType", "remote-stream-e2e",
                "result", "remote-task-executed",
                "runId", task.runId().value(),
                "nodeId", task.nodeId().value(),
                "attempt", task.attempt());

        return Uni.createFrom().item(SimpleNodeExecutionResult.success(
                task.runId(),
                task.nodeId(),
                task.attempt(),
                output,
                task.token(),
                Duration.ZERO));
    }
}
