package tech.kayys.gamelan.plugin.validator;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import tech.kayys.gamelan.engine.plugin.GamelanPlugin;

/**
 * Plugin interface for workflow validators
 * 
 * Validator plugins can add custom validation rules for workflow definitions.
 */
public interface WorkflowValidatorPlugin extends GamelanPlugin {

    /**
     * Validate a workflow definition
     * 
     * @param definition the workflow definition to validate
     * @return list of validation errors (empty if valid)
     */
    List<ValidationError> validate(WorkflowDefinitionInfo definition);

    /**
     * Get the validation rules provided by this plugin
     * 
     * @return list of validation rule descriptions
     */
    List<String> getValidationRules();

    /**
     * Workflow definition information
     */
    interface WorkflowDefinitionInfo {
        String definitionId();

        String name();

        String version();

        List<NodeDefinitionInfo> nodes();

        List<TransitionInfo> transitions();

        /**
         * Explicit execution prerequisites, distinct from conditional control-flow
         * transitions. The default preserves compatibility with existing plugins
         * and callers that expose only the legacy transition list.
         */
        default List<DependencyInfo> dependencies() {
            return List.of();
        }

        /**
         * Indicates whether {@link #dependencies()} is authoritative, including
         * when the workflow has no dependency edges. Legacy implementations may
         * leave this false and continue exposing their graph through transitions.
         */
        default boolean hasExplicitDependencies() {
            return false;
        }

        /**
         * Canonical immutable prerequisite topology, when supplied by the runtime.
         * Legacy and standalone callers may omit it and retain the dependency/
         * transition adaptation path.
         */
        default Optional<DependencyTopology> dependencyTopology() {
            return Optional.empty();
        }
    }

    /**
     * Node definition information
     */
    interface NodeDefinitionInfo {
        String nodeId();

        String nodeType();

        java.util.Map<String, Object> configuration();
    }

    /**
     * Transition information
     */
    interface TransitionInfo {
        String fromNodeId();

        String toNodeId();

        String condition();

        /** Optional control-flow outcome such as SUCCESS, FAILURE, or DEFAULT. */
        default String transitionType() {
            return null;
        }
    }

    /**
     * Unconditional execution prerequisite: {@code fromNodeId} must complete
     * before {@code toNodeId} is eligible to execute.
     */
    interface DependencyInfo {
        String fromNodeId();

        String toNodeId();
    }

    /**
     * Immutable, runtime-neutral snapshot of the canonical prerequisite graph.
     *
     * Maps are keyed by every workflow node ID. Predecessors and successors
     * contain distinct adjacent node IDs; roots and topological order are
     * deterministic snapshots supplied by the compiler.
     */
    record DependencyTopology(
            Map<String, List<String>> predecessorsByNode,
            Map<String, List<String>> successorsByNode,
            List<String> rootNodeIds,
            List<String> topologicalOrder) {
        public DependencyTopology {
            predecessorsByNode = immutableAdjacency(predecessorsByNode);
            successorsByNode = immutableAdjacency(successorsByNode);
            rootNodeIds = rootNodeIds != null ? List.copyOf(rootNodeIds) : List.of();
            topologicalOrder = topologicalOrder != null ? List.copyOf(topologicalOrder) : List.of();
        }

        private static Map<String, List<String>> immutableAdjacency(Map<String, List<String>> source) {
            if (source == null || source.isEmpty()) {
                return Map.of();
            }
            java.util.LinkedHashMap<String, List<String>> copy = new java.util.LinkedHashMap<>();
            source.forEach((nodeId, adjacent) ->
                    copy.put(nodeId, adjacent != null ? List.copyOf(adjacent) : List.of()));
            return java.util.Collections.unmodifiableMap(copy);
        }
    }

    /**
     * Validation error
     */
    record ValidationError(
            String rule,
            String message,
            String location,
            Severity severity) {
        public enum Severity {
            ERROR, WARNING, INFO
        }
    }
}
