package tech.kayys.gamelan.engine.workflow;

import java.util.Objects;

import tech.kayys.gamelan.engine.node.NodeId;

/**
 * Explicit data-flow binding between a producer output and consumer input.
 *
 * <p>A binding is distinct from {@code dependsOn} prerequisite edges and
 * conditional control-flow transitions. A binding also establishes a data
 * availability prerequisite for the target node.</p>
 */
public record DataBinding(
        NodeId sourceNodeId,
        String sourcePort,
        NodeId targetNodeId,
        String targetPort) {

    public DataBinding {
        Objects.requireNonNull(sourceNodeId, "Source node ID cannot be null");
        Objects.requireNonNull(targetNodeId, "Target node ID cannot be null");
        if (sourcePort == null || sourcePort.isBlank()) {
            throw new IllegalArgumentException("Source port cannot be blank");
        }
        if (targetPort == null || targetPort.isBlank()) {
            throw new IllegalArgumentException("Target port cannot be blank");
        }
    }
}
