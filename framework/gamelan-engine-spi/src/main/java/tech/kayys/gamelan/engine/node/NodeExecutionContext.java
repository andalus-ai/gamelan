package tech.kayys.gamelan.engine.node;

import java.util.Map;
import java.util.Optional;

import tech.kayys.gamelan.engine.context.EngineContext;
import tech.kayys.gamelan.engine.context.RequestContextSnapshot;
import tech.kayys.gamelan.engine.context.WorkflowContext;

public interface NodeExecutionContext {

    EngineContext engine();

    WorkflowContext workflow();

    /**
     * Immutable identity to carry across asynchronous or remote executor boundaries.
     * Older/custom implementations may omit it.
     */
    default Optional<RequestContextSnapshot> requestContextSnapshot() {
        return Optional.empty();
    }

    default NodeContext node() {
        throw new UnsupportedOperationException("Current node context is not available");
    }

    default Map<String, Object> variables() {
        return workflow().variables();
    }

    void emitEvent(String type, Object payload);

    void setVariable(String key, Object value);

    void suspend(String reason);
}
