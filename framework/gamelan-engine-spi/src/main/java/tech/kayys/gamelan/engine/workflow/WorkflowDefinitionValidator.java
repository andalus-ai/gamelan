package tech.kayys.gamelan.engine.workflow;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import tech.kayys.gamelan.engine.error.GamelanException;
import tech.kayys.gamelan.engine.executor.ExecutorSelectionPolicy;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.run.Transition;
import tech.kayys.gamelan.engine.run.ValidationResult;

/**
 * Canonical framework-neutral validation for workflow definitions.
 *
 * <p>This class owns definition invariants. Runtime validators may add policy
 * diagnostics, but must not replace or weaken these checks.</p>
 */
public final class WorkflowDefinitionValidator {

    private WorkflowDefinitionValidator() {
    }

    public static ValidationResult validate(WorkflowDefinition definition) {
        if (definition == null) {
            return ValidationResult.failure(
                    "Workflow definition cannot be null",
                    List.of("Workflow definition cannot be null"));
        }

        List<String> errors = new ArrayList<>();
        validateNodes(definition, errors);
        validateExecutorSelection(definition, errors);
        validateDependencies(definition, errors);
        validateTransitions(definition, errors);
        validateIO(definition, errors);
        validateBindings(definition, errors);

        if (definition.mode() == WorkflowMode.DAG && hasCircularDependencies(definition)) {
            errors.add("DAG workflow contains circular dependencies");
        }

        return errors.isEmpty()
                ? ValidationResult.success()
                : ValidationResult.failure("Invalid workflow definition", errors);
    }

    private static void validateNodes(WorkflowDefinition definition, List<String> errors) {
        if (definition.nodes().isEmpty()) {
            errors.add("Workflow must have at least one node");
            return;
        }

        Set<NodeId> seen = new HashSet<>();
        for (NodeDefinition node : definition.nodes()) {
            if (node.id().value().isBlank()) {
                errors.add("Node id cannot be blank");
            }
            if (!seen.add(node.id())) {
                errors.add("Duplicate node id: " + node.id().value());
            }
        }

        if (definition.getStartNodes().isEmpty()) {
            errors.add("Workflow must have at least one start node");
        }
    }

    private static void validateExecutorSelection(WorkflowDefinition definition, List<String> errors) {
        for (NodeDefinition node : definition.nodes()) {
            try {
                ExecutorSelectionPolicy policy = ExecutorSelectionPolicy.fromContext(node.configuration());
                for (String error : policy.validationErrors()) {
                    errors.add("Node " + node.id().value() + " has invalid executor selection: " + error);
                }
            } catch (GamelanException error) {
                errors.add("Node " + node.id().value()
                        + " has invalid executor selection: "
                        + error.getSafeMessage());
            }
        }
    }

    /**
     * Detects dependency cycles with an explicit DFS stack. Workflow definitions can
     * contain very deep graphs, so cycle validation must not consume the JVM call stack.
     */
    private static boolean hasCircularDependencies(WorkflowDefinition definition) {
        Map<NodeId, List<NodeId>> graph = buildDependencyGraph(definition);
        Set<NodeId> visited = new HashSet<>();
        Set<NodeId> active = new HashSet<>();

        for (NodeId start : graph.keySet()) {
            if (!visited.add(start)) {
                continue;
            }

            Deque<NodeId> path = new ArrayDeque<>();
            Map<NodeId, Iterator<NodeId>> dependencyIterators = new HashMap<>();
            path.push(start);
            active.add(start);
            dependencyIterators.put(start, graph.getOrDefault(start, List.of()).iterator());

            while (!path.isEmpty()) {
                NodeId current = path.peek();
                Iterator<NodeId> dependencies = dependencyIterators.get(current);

                if (!dependencies.hasNext()) {
                    path.pop();
                    active.remove(current);
                    dependencyIterators.remove(current);
                    continue;
                }

                NodeId dependency = dependencies.next();
                if (active.contains(dependency)) {
                    return true;
                }
                if (visited.add(dependency)) {
                    path.push(dependency);
                    active.add(dependency);
                    dependencyIterators.put(
                            dependency,
                            graph.getOrDefault(dependency, List.of()).iterator());
                }
            }
        }

        return false;
    }

    private static Map<NodeId, List<NodeId>> buildDependencyGraph(WorkflowDefinition definition) {
        Map<NodeId, List<NodeId>> graph = new HashMap<>();
        for (NodeDefinition node : definition.nodes()) {
            graph.put(node.id(), new ArrayList<>(node.dependsOn()));
        }
        for (DataBinding binding : definition.bindings()) {
            List<NodeId> dependencies = graph.get(binding.targetNodeId());
            if (dependencies != null && !dependencies.contains(binding.sourceNodeId())) {
                dependencies.add(binding.sourceNodeId());
            }
        }
        Map<NodeId, List<NodeId>> immutable = new HashMap<>();
        graph.forEach((nodeId, dependencies) -> immutable.put(nodeId, List.copyOf(dependencies)));
        return immutable;
    }

    private static void validateDependencies(WorkflowDefinition definition, List<String> errors) {
        Set<NodeId> nodeIds = definition.nodes().stream()
                .map(NodeDefinition::id)
                .collect(Collectors.toSet());

        for (NodeDefinition node : definition.nodes()) {
            for (NodeId dependency : node.dependsOn()) {
                if (node.id().equals(dependency)) {
                    errors.add("Node " + node.id().value() + " cannot depend on itself");
                }
                if (!nodeIds.contains(dependency)) {
                    errors.add("Node " + node.id().value()
                            + " references unknown dependency: " + dependency.value());
                }
            }
        }
    }

    private static void validateTransitions(WorkflowDefinition definition, List<String> errors) {
        Set<NodeId> nodeIds = definition.nodes().stream()
                .map(NodeDefinition::id)
                .collect(Collectors.toSet());

        for (NodeDefinition node : definition.nodes()) {
            for (Transition transition : node.transitions()) {
                if (transition.type() == null) {
                    errors.add("Node " + node.id().value() + " has transition without type");
                }
                if (transition.targetNodeId() != null && !nodeIds.contains(transition.targetNodeId())) {
                    errors.add("Node " + node.id().value()
                            + " transitions to unknown node: " + transition.targetNodeId().value());
                }
            }
        }
    }

    private static void validateIO(WorkflowDefinition definition, List<String> errors) {
        definition.inputs().keySet().stream()
                .filter(key -> key == null || key.isBlank())
                .forEach(key -> errors.add("Workflow input name cannot be blank"));
        definition.outputs().keySet().stream()
                .filter(key -> key == null || key.isBlank())
                .forEach(key -> errors.add("Workflow output name cannot be blank"));
    }
    private static void validateBindings(WorkflowDefinition definition, List<String> errors) {
        Map<NodeId, NodeDefinition> nodes = definition.nodes().stream()
                .collect(Collectors.toMap(NodeDefinition::id, node -> node, (left, right) -> left));
        Set<String> boundInputs = new HashSet<>();
        for (DataBinding binding : definition.bindings()) {
            NodeDefinition source = nodes.get(binding.sourceNodeId());
            NodeDefinition target = nodes.get(binding.targetNodeId());
            if (source == null || target == null) {
                errors.add("Data binding references unknown source or target node");
                continue;
            }
            String targetKey = binding.targetNodeId().value() + ":" + binding.targetPort();
            if (!boundInputs.add(targetKey)) {
                errors.add("Node " + binding.targetNodeId().value()
                        + " input port " + binding.targetPort() + " has multiple bindings");
            }
            var sourcePort = source.outputs().stream()
                    .filter(port -> port.name().equals(binding.sourcePort())).findFirst();
            var targetPort = target.inputs().stream()
                    .filter(port -> port.name().equals(binding.targetPort())).findFirst();
            if (sourcePort.isEmpty()) {
                errors.add("Data binding references unknown output port "
                        + binding.sourceNodeId().value() + ":" + binding.sourcePort());
                continue;
            }
            if (targetPort.isEmpty()) {
                errors.add("Data binding references unknown input port "
                        + binding.targetNodeId().value() + ":" + binding.targetPort());
                continue;
            }
            if (!sourcePort.get().type().equals(targetPort.get().type())) {
                errors.add("Data binding type mismatch from "
                        + binding.sourceNodeId().value() + ":" + binding.sourcePort()
                        + " to " + binding.targetNodeId().value() + ":" + binding.targetPort());
            }
        }
        for (NodeDefinition node : definition.nodes()) {
            for (var input : node.inputs()) {
                String key = node.id().value() + ":" + input.name();
                if (input.required() && input.defaultValue() == null && !boundInputs.contains(key)) {
                    errors.add("Required input port is not bound: " + key);
                }
            }
        }
    }

}
