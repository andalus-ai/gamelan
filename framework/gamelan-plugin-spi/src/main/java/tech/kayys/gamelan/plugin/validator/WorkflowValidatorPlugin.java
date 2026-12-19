package tech.kayys.gamelan.plugin.validator;

import java.util.List;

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
