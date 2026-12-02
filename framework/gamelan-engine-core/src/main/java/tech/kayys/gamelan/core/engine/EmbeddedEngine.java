package tech.kayys.gamelan.core.engine;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Minimal embedded lifecycle facade around the engine contract.
 *
 * <p>The host owns service construction and resource lifecycle. Starting this
 * facade initializes the workflow engine exactly once; it does not create
 * network listeners, worker pools, or persistence infrastructure.</p>
 */
public final class EmbeddedEngine {

    public enum State {
        NEW,
        STARTED,
        FAILED
    }

    private final WorkflowEngine workflowEngine;
    private final EmbeddedEngineContext context;
    private final AtomicReference<State> state = new AtomicReference<>(State.NEW);

    public EmbeddedEngine(WorkflowEngine workflowEngine, EmbeddedEngineContext context) {
        this.workflowEngine = Objects.requireNonNull(workflowEngine, "workflowEngine");
        this.context = Objects.requireNonNull(context, "context");
    }

    public synchronized void start() {
        State current = state.get();
        if (current == State.STARTED) {
            return;
        }
        if (current == State.FAILED) {
            throw new IllegalStateException("Embedded engine initialization previously failed");
        }
        try {
            workflowEngine.initialize(context);
            state.set(State.STARTED);
        } catch (RuntimeException | Error failure) {
            state.set(State.FAILED);
            throw failure;
        }
    }

    public State state() {
        return state.get();
    }

    public EmbeddedEngineContext context() {
        return context;
    }
}
