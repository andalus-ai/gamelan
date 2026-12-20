package tech.kayys.gamelan.engine.node;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.annotation.JsonIgnore;

import tech.kayys.gamelan.engine.error.ErrorCode;
import tech.kayys.gamelan.engine.error.GamelanException;
import tech.kayys.gamelan.engine.payload.ExecutionPayloads;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.run.Transition;
import tech.kayys.gamelan.engine.run.Transition.TransitionType;

/**
 * Immutable definition of an individual workflow step.
 */
public record NodeDefinition(
        NodeId id,
        String name,
        NodeType type,
        String executorType,
        Map<String, Object> configuration,
        List<NodeId> dependsOn,
        List<Transition> transitions,
        RetryPolicy retryPolicy,
        Duration timeout,
        boolean critical,
        List<InputDefinition> inputs,
        List<OutputDefinition> outputs) {

    /**
     * Compatibility constructor for definitions created before node-level ports.
     */
    public NodeDefinition(
            NodeId id,
            String name,
            NodeType type,
            String executorType,
            Map<String, Object> configuration,
            List<NodeId> dependsOn,
            List<Transition> transitions,
            RetryPolicy retryPolicy,
            Duration timeout,
            boolean critical) {
        this(id, name, type, executorType, configuration, dependsOn, transitions,
                retryPolicy, timeout, critical, List.of(), List.of());
    }

    public NodeDefinition {
        Objects.requireNonNull(id, "Node ID cannot be null");
        Objects.requireNonNull(type, "Node type cannot be null");
        Objects.requireNonNull(executorType, "Executor type cannot be null");

        name = (name != null && !name.isBlank()) ? name : id.value();
        dependsOn = dependsOn != null ? List.copyOf(dependsOn) : List.of();
        transitions = transitions != null ? List.copyOf(transitions) : List.of();
        configuration = ExecutionPayloads.immutableMap(configuration);
        retryPolicy = retryPolicy != null ? retryPolicy : RetryPolicy.none();
        timeout = timeout != null ? timeout : Duration.ZERO;
        inputs = inputs != null ? List.copyOf(inputs) : List.of();
        outputs = outputs != null ? List.copyOf(outputs) : List.of();

        validateTransitions(transitions, id);
        validateConfiguration(type, configuration, id);
        validatePorts(inputs, outputs, id);
    }

    @JsonIgnore
    public boolean isStartNode() {
        return dependsOn.isEmpty();
    }

    @JsonIgnore
    public boolean isEndNode() {
        return transitions.isEmpty();
    }

    public boolean isCritical() {
        return critical;
    }

    public List<Transition> transitionsFor(TransitionType type) {
        return transitions.stream().filter(t -> t.type() == type).toList();
    }

    public Optional<Transition> defaultTransition() {
        return transitions.stream().filter(Transition::isDefault).findFirst();
    }

    public <T> Optional<T> config(String key, Class<T> type) {
        Object value = configuration.get(key);
        if (value == null) {
            return Optional.empty();
        }
        if (!type.isInstance(value)) {
            throw new GamelanException(
                    ErrorCode.CONFIG_INVALID,
                    "Config key '" + key + "' expected " + type.getSimpleName());
        }
        return Optional.of(type.cast(value));
    }

    public boolean hasConfig(String key) {
        return configuration.containsKey(key);
    }

    private static void validateTransitions(List<Transition> transitions, NodeId id) {
        long defaultCount = transitions.stream().filter(Transition::isDefault).count();
        if (defaultCount > 1) {
            throw new GamelanException(
                    ErrorCode.WORKFLOW_INVALID_DEFINITION,
                    "Node " + id.value() + " has multiple default transitions");
        }
    }

    private static void validateConfiguration(NodeType type, Map<String, Object> configuration, NodeId id) {
        if (type == NodeType.EXECUTOR && configuration.isEmpty()) {
            throw new GamelanException(
                    ErrorCode.CONFIG_MISSING,
                    "Executor node must have configuration: " + id.value());
        }
    }

    private static void validatePorts(
            List<InputDefinition> inputs,
            List<OutputDefinition> outputs,
            NodeId id) {
        java.util.Set<String> inputNames = new java.util.HashSet<>();
        for (InputDefinition input : inputs) {
            if (input == null || input.name() == null || input.name().isBlank()
                    || input.type() == null || input.type().isBlank() || !inputNames.add(input.name())) {
                throw new GamelanException(
                        ErrorCode.WORKFLOW_INVALID_DEFINITION,
                        "Node " + id.value() + " has an invalid or duplicate input port");
            }
        }
        java.util.Set<String> outputNames = new java.util.HashSet<>();
        for (OutputDefinition output : outputs) {
            if (output == null || output.name() == null || output.name().isBlank()
                    || output.type() == null || output.type().isBlank() || !outputNames.add(output.name())) {
                throw new GamelanException(
                        ErrorCode.WORKFLOW_INVALID_DEFINITION,
                        "Node " + id.value() + " has an invalid or duplicate output port");
            }
        }
    }

    @JsonIgnore
    public boolean hasRetry() {
        return retryPolicy.maxAttempts() > 1;
    }

    @JsonIgnore
    public boolean hasTimeout() {
        return !timeout.isZero() && !timeout.isNegative();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private NodeId id;
        private String name;
        private NodeType type = NodeType.EXECUTOR;
        private String executorType = "unspecified";
        private Map<String, Object> configuration = new java.util.HashMap<>();
        private List<NodeId> dependsOn = new java.util.ArrayList<>();
        private List<Transition> transitions = new java.util.ArrayList<>();
        private RetryPolicy retryPolicy;
        private Duration timeout;
        private boolean critical;
        private List<InputDefinition> inputs = new java.util.ArrayList<>();
        private List<OutputDefinition> outputs = new java.util.ArrayList<>();

        public Builder id(NodeId id) { this.id = id; return this; }
        public Builder name(String name) { this.name = name; return this; }
        public Builder type(NodeType type) { this.type = type; return this; }
        public Builder type(String type) { this.executorType = type; return this; }
        public Builder executorType(String executorType) { this.executorType = executorType; return this; }
        public Builder configuration(Map<String, Object> configuration) {
            this.configuration = ExecutionPayloads.mutableMap(configuration); return this;
        }
        public Builder addConfig(String key, Object value) {
            this.configuration.put(key, ExecutionPayloads.immutableValue(value)); return this;
        }
        public Builder dependsOn(List<NodeId> dependsOn) {
            this.dependsOn = new java.util.ArrayList<>(dependsOn); return this;
        }
        public Builder addDependency(NodeId nodeId) { this.dependsOn.add(nodeId); return this; }
        public Builder transitions(List<Transition> transitions) {
            this.transitions = new java.util.ArrayList<>(transitions); return this;
        }
        public Builder retryPolicy(RetryPolicy retryPolicy) { this.retryPolicy = retryPolicy; return this; }
        public Builder timeout(Duration timeout) { this.timeout = timeout; return this; }
        public Builder critical(boolean critical) { this.critical = critical; return this; }
        public Builder inputs(List<InputDefinition> inputs) {
            this.inputs = new java.util.ArrayList<>(inputs); return this;
        }
        public Builder addInput(InputDefinition input) { this.inputs.add(input); return this; }
        public Builder outputs(List<OutputDefinition> outputs) {
            this.outputs = new java.util.ArrayList<>(outputs); return this;
        }
        public Builder addOutput(OutputDefinition output) { this.outputs.add(output); return this; }

        public Builder isStartNode(boolean start) { return this; }
        public Builder isEndNode(boolean end) { return this; }

        public NodeDefinition build() {
            return new NodeDefinition(id, name, type, executorType, configuration, dependsOn,
                    transitions, retryPolicy, timeout, critical, inputs, outputs);
        }
    }
}
