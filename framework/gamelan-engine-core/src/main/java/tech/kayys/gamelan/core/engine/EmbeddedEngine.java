package tech.kayys.gamelan.core.engine;

import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import tech.kayys.gamelan.engine.plugin.PluginRegistry;
import tech.kayys.gamelan.engine.plugin.PluginRegistry.LoadedPlugin;
import tech.kayys.gamelan.engine.plugin.PluginRegistry.PluginState;

/**
 * Minimal embedded lifecycle facade around the engine contract.
 *
 * <p>The host owns service construction and resource lifecycle. Starting this
 * facade initializes the workflow engine exactly once; it does not create
 * network listeners, worker pools, or persistence infrastructure. Closing
 * the facade stops plugins that are registered as STARTED. Other supplied
 * services remain owned by the host.</p>
 */
public final class EmbeddedEngine implements AutoCloseable {

    public enum State {
        NEW,
        STARTED,
        FAILED,
        STOPPED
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
        if (current == State.STOPPED) {
            throw new IllegalStateException("Embedded engine has been stopped and cannot be restarted");
        }
        try {
            workflowEngine.initialize(context);
            state.set(State.STARTED);
        } catch (RuntimeException | Error failure) {
            state.set(State.FAILED);
            throw failure;
        }
    }

    /**
     * Stops started plugins in deterministic reverse plugin-id order.
     *
     * <p>Plugin stop failures do not prevent the remaining plugins from being
     * stopped. The first failure is reported and subsequent failures are
     * attached as suppressed exceptions. The host remains responsible for
     * closing all other services supplied to {@link EmbeddedEngineContext}.</p>
     */
    @Override
    public synchronized void close() {
        if (state.get() == State.STOPPED) {
            return;
        }

        RuntimeException aggregate = null;
        PluginRegistry registry = context.pluginRegistry();
        Map<String, LoadedPlugin> plugins = registry.getAllPlugins();

        for (Map.Entry<String, LoadedPlugin> entry : plugins.entrySet().stream()
                .sorted(Map.Entry.comparingByKey(Comparator.reverseOrder()))
                .toList()) {
            LoadedPlugin loaded = entry.getValue();
            if (loaded == null || loaded.getState() != PluginState.STARTED) {
                continue;
            }
            try {
                loaded.getPlugin().stop();
                loaded.setState(PluginState.STOPPED);
            } catch (Exception failure) {
                if (aggregate == null) {
                    aggregate = new IllegalStateException(
                            "One or more Gamelan plugins failed to stop");
                }
                aggregate.addSuppressed(new IllegalStateException(
                        "Failed to stop plugin '" + entry.getKey() + "'", failure));
            }
        }

        state.set(State.STOPPED);
        if (aggregate != null) {
            throw aggregate;
        }
    }

    public State state() {
        return state.get();
    }

    public EmbeddedEngineContext context() {
        return context;
    }
}
