package tech.kayys.gamelan.dag;

import java.util.List;

import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;

/**
 * Legacy compatibility SPI for DAG ready-node ordering.
 *
 * @deprecated The workflow engine now derives readiness and ordering from the
 *             canonical {@code CompiledWorkflowDefinition}. Implementations of
 *             this SPI are not consulted by the engine. Keep this contract only
 *             for source compatibility with integrations while they migrate.
 */
@Deprecated(since = "0.1.2", forRemoval = false)
public interface DagSchedulerService {
    List<NodeId> orderReadyNodes(WorkflowDefinition definition, List<NodeId> readyNodes);
}
