package tech.kayys.gamelan.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.error.GamelanException;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowMode;

class CompiledWorkflowDefinitionTest {

    @Test
    void compileDag_ordersNodesTopologicallyAndBuildsBothDependencyIndexes() {
        NodeDefinition downstream = node("downstream", List.of("middle"));
        NodeDefinition root = node("root", List.of());
        NodeDefinition middle = node("middle", List.of("root"));

        CompiledWorkflowDefinition compiled = CompiledWorkflowDefinition.compile(
                workflow(WorkflowMode.DAG, List.of(downstream, root, middle)));

        assertEquals(
                List.of("root", "middle", "downstream"),
                compiled.orderedNodes().stream().map(node -> node.id().value()).toList());
        assertEquals(List.of(NodeId.of("root")), compiled.dependencies(NodeId.of("middle")));
        assertEquals(List.of(NodeId.of("middle")), compiled.dependencies(NodeId.of("downstream")));
        assertEquals(
                List.of(NodeId.of("middle")),
                compiled.dependentsByNode().get(NodeId.of("root")));
        assertEquals(
                List.of(NodeId.of("downstream")),
                compiled.dependentsByNode().get(NodeId.of("middle")));
        assertEquals(List.of(NodeId.of("root")), compiled.startNodeIds());
        assertEquals(3, compiled.nodeCount());
    }

    @Test
    void compileFlow_preservesDefinitionOrder() {
        CompiledWorkflowDefinition compiled = CompiledWorkflowDefinition.compile(
                workflow(WorkflowMode.FLOW, List.of(
                        node("third", List.of("second")),
                        node("first", List.of()),
                        node("second", List.of("first")))));

        assertEquals(
                List.of("third", "first", "second"),
                compiled.orderedNodes().stream().map(node -> node.id().value()).toList());
    }

    @Test
    void compile_rejectsCyclicDagBeforeProducingTopology() {
        WorkflowDefinition definition = workflow(WorkflowMode.DAG, List.of(
                node("root", List.of()),
                node("a", List.of("b")),
                node("b", List.of("a"))));

        GamelanException error = assertThrows(
                GamelanException.class,
                () -> CompiledWorkflowDefinition.compile(definition));

        assertTrue(error.getSafeMessage().contains("DAG workflow contains circular dependencies"));
    }

    @Test
    void compile_exposesImmutableTopologySnapshots() {
        CompiledWorkflowDefinition compiled = CompiledWorkflowDefinition.compile(
                workflow(WorkflowMode.DAG, List.of(
                        node("root", List.of()),
                        node("child", List.of("root")))));

        assertThrows(UnsupportedOperationException.class,
                () -> compiled.orderedNodes().add(node("other", List.of())));
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.nodesById().put(NodeId.of("other"), node("other", List.of())));
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.dependenciesByNode().put(NodeId.of("other"), List.of()));
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.dependenciesByNode().get(NodeId.of("child")).add(NodeId.of("other")));
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.dependentsByNode().get(NodeId.of("root")).add(NodeId.of("other")));
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.startNodeIds().add(NodeId.of("other")));
    }

    @Test
    void compile_nullDefinition_failsFast() {
        IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> CompiledWorkflowDefinition.compile(null));

        assertTrue(error.getMessage().contains("WorkflowDefinition cannot be null"));
    }

    private static WorkflowDefinition workflow(WorkflowMode mode, List<NodeDefinition> nodes) {
        return new WorkflowDefinition(
                WorkflowDefinitionId.of("wf-topology"),
                TenantId.of("tenant-topology"),
                "Topology test",
                "1.0.0",
                null,
                mode,
                nodes,
                Map.of(),
                Map.of(),
                null,
                RetryPolicy.none(),
                CompensationPolicy.disabled());
    }

    private static NodeDefinition node(String id, List<String> dependencies) {
        return new NodeDefinition(
                NodeId.of(id),
                id,
                NodeType.TASK,
                "local",
                Map.of(),
                dependencies.stream().map(NodeId::of).toList(),
                List.of(),
                RetryPolicy.none(),
                Duration.ZERO,
                false);
    }
}
