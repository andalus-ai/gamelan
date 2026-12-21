package tech.kayys.gamelan.dag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import tech.kayys.gamelan.engine.plugin.PluginContext;
import tech.kayys.gamelan.engine.plugin.PluginException;
import tech.kayys.gamelan.engine.plugin.PluginMetadata;
import tech.kayys.gamelan.engine.plugin.PluginMetadataBuilder;
import tech.kayys.gamelan.engine.plugin.ServiceRegistry;
import tech.kayys.gamelan.plugin.validator.WorkflowValidatorPlugin;

/**
 * Optional DAG validator plugin.
 * Enforces acyclic workflow semantics when DAG mode is enabled.
 */
public class DagValidatorPlugin implements WorkflowValidatorPlugin {

    private DagValidatorConfig config = DagValidatorConfig.defaults();

    private ServiceRegistry serviceRegistry;

    /** Exact scheduler instance installed by this plugin, if any. */
    private DagSchedulerService ownedSchedulerService;

    private static final PluginMetadata METADATA = PluginMetadataBuilder.builder()
            .id("gamelan-dag")
            .name("Gamelan DAG Validator")
            .version("1.0.0")
            .author("Wayang")
            .description("DAG validation rules for Gamelan workflows")
            .build();

    @Override
    public void initialize(PluginContext context) throws PluginException {
        if (context == null) {
            return;
        }
        ServiceRegistry nextRegistry = context.getServiceRegistry();
        if (serviceRegistry != nextRegistry) {
            unregisterOwnedSchedulerService();
            serviceRegistry = nextRegistry;
        }
        config = DagValidatorConfig.from(context);
        if (serviceRegistry != null) {
            Optional<DagSchedulerService> current = serviceRegistry.getService(DagSchedulerService.class);
            if (current.isPresent()) {
                // Reinitialization must retain ownership only while our exact
                // registration is still installed; host replacements are external.
                if (current.get() != ownedSchedulerService) {
                    ownedSchedulerService = null;
                }
            } else {
                ownedSchedulerService = new DefaultDagSchedulerService();
                serviceRegistry.registerService(DagSchedulerService.class, ownedSchedulerService);
            }
        }
    }

    @Override
    public void start() throws PluginException {
        // No-op for now
    }

    @Override
    public void stop() throws PluginException {
        unregisterOwnedSchedulerService();
    }

    private void unregisterOwnedSchedulerService() {
        if (ownedSchedulerService != null && serviceRegistry != null) {
            // The host may have replaced our registration since initialization.
            // Never remove a service instance that this plugin did not install.
            if (serviceRegistry.getService(DagSchedulerService.class)
                    .filter(current -> current == ownedSchedulerService)
                    .isPresent()) {
                serviceRegistry.unregisterService(DagSchedulerService.class);
            }
        }
        ownedSchedulerService = null;
    }

    @Override
    public PluginMetadata getMetadata() {
        return METADATA;
    }

    @Override
    public List<ValidationError> validate(WorkflowDefinitionInfo definition) {
        List<ValidationError> errors = new ArrayList<>();

        // Check if DAG validation is enabled
        if (!isDagValidatorEnabled()) {
            return errors;
        }

        if (definition.nodes() == null || definition.nodes().isEmpty()) {
            errors.add(error("dag.empty", "Workflow must have at least one node", "workflow"));
            return errors;
        }

        // Build adjacency map once for efficiency
        GraphAnalysis graph = analyzeGraph(definition);
        Map<String, Set<String>> adjacency = graph.outgoing();

        // Detect cycles and capture the diagnostic path in a single DFS traversal.
        List<String> cyclePath = graph.cycleCheckRequired() ? findCyclePath(adjacency) : null;
        boolean cyclic = cyclePath != null;
        if (cyclic) {
            errors.add(error(
                    "dag.cycle",
                    "Cycle detected: " + String.join(" -> ", cyclePath),
                    "workflow"));
        }

        // Check for single root if required
        if (!isAllowMultipleRoots()) {
            long roots = graph.roots().size();
            if (roots == 0) {
                errors.add(error("dag.no-root", "DAG must have at least one root node", "workflow"));
            } else if (roots != 1) {
                errors.add(error("dag.multiple-roots", "DAG must have exactly one root node, found: " + roots, "workflow"));
            }
        }

        // Check for orphan nodes if required
        if (!isAllowOrphanNodes()) {
            Set<String> orphanNodes = findOrphanNodes(graph, definition.nodes());
            for (String orphanNodeId : orphanNodes) {
                errors.add(error("dag.orphan", "Orphan node detected: " + orphanNodeId, orphanNodeId));
            }
        }

        // Additional validations for DAG completeness
        errors.addAll(validateNodeConnectivity(graph, definition.nodes()));

        // Depth and width are DAG metrics. Do not run their longest-path traversals
        // when a cycle exists: level updates would otherwise continue indefinitely.
        if (!cyclic) {
            errors.addAll(validateSizeConstraints(graph));
        }

        return errors;
    }

    @Override
    public List<String> getValidationRules() {
        List<String> rules = new ArrayList<>();
        rules.add("No cycles");
        if (!isAllowMultipleRoots()) {
            rules.add("Single root (configurable)");
        } else {
            rules.add("Multiple roots allowed (configurable)");
        }
        if (!isAllowOrphanNodes()) {
            rules.add("No orphan nodes (configurable)");
        } else {
            rules.add("Orphan nodes allowed (configurable)");
        }
        rules.add("All nodes must be reachable from root");
        rules.add("Depth and width constraints (configurable)");
        return rules;
    }

    private ValidationError error(String rule, String message, String location) {
        return new ValidationError(rule, message, location, ValidationError.Severity.ERROR);
    }

    private ValidationError warning(String rule, String message, String location) {
        return new ValidationError(rule, message, location, ValidationError.Severity.WARNING);
    }

    private record GraphAnalysis(
            Map<String, Set<String>> outgoing,
            Map<String, Set<String>> incoming,
            Set<String> roots,
            List<String> topologicalOrder,
            boolean cycleCheckRequired) {
    }

    /**
     * Prefer the compiler's immutable topology snapshot. Legacy standalone
     * callers retain the dependency/transition adaptation path and local cycle
     * diagnostics; a supplied snapshot is already proof of successful canonical
     * DAG compilation, so repeating cycle detection would duplicate work.
     */
    private GraphAnalysis analyzeGraph(WorkflowDefinitionInfo definition) {
        Optional<WorkflowValidatorPlugin.DependencyTopology> supplied =
                definition.dependencyTopology();
        if (supplied != null && supplied.isPresent()) {
            WorkflowValidatorPlugin.DependencyTopology topology = supplied.get();
            Map<String, Set<String>> outgoing = new HashMap<>();
            Map<String, Set<String>> incoming = new HashMap<>();
            for (NodeDefinitionInfo node : definition.nodes()) {
                if (node != null && node.nodeId() != null) {
                    outgoing.put(node.nodeId(), new HashSet<>());
                    incoming.put(node.nodeId(), new HashSet<>());
                }
            }
            topology.successorsByNode().forEach((from, targets) -> {
                if (targets != null) {
                    for (String to : targets) {
                        if (from != null && to != null) {
                            addEdge(outgoing, incoming, from, to);
                        }
                    }
                }
            });
            Set<String> roots = new HashSet<>(topology.rootNodeIds());
            return new GraphAnalysis(outgoing, incoming, roots, topology.topologicalOrder(), false);
        }

        Map<String, Set<String>> outgoing = new HashMap<>();
        Map<String, Set<String>> incoming = new HashMap<>();
        for (NodeDefinitionInfo node : definition.nodes()) {
            if (node != null && node.nodeId() != null) {
                incoming.put(node.nodeId(), new HashSet<>());
                outgoing.put(node.nodeId(), new HashSet<>());
            }
        }
        if (definition.hasExplicitDependencies()) {
            List<WorkflowValidatorPlugin.DependencyInfo> dependencies = definition.dependencies();
            if (dependencies != null) {
                for (WorkflowValidatorPlugin.DependencyInfo dependency : dependencies) {
                    if (dependency == null
                            || dependency.fromNodeId() == null
                            || dependency.toNodeId() == null) {
                        continue;
                    }
                    addEdge(outgoing, incoming, dependency.fromNodeId(), dependency.toNodeId());
                }
            }
        } else if (definition.transitions() != null) {
            // Backward compatibility: legacy WorkflowDefinitionInfo implementations
            // represented their graph exclusively through TransitionInfo.
            for (TransitionInfo transition : definition.transitions()) {
                if (transition == null
                        || transition.fromNodeId() == null
                        || transition.toNodeId() == null) {
                    continue;
                }
                addEdge(outgoing, incoming, transition.fromNodeId(), transition.toNodeId());
            }
        }
        Set<String> roots = new HashSet<>();
        for (NodeDefinitionInfo node : definition.nodes()) {
            if (node != null && node.nodeId() != null
                    && incoming.getOrDefault(node.nodeId(), Set.of()).isEmpty()) {
                roots.add(node.nodeId());
            }
        }
        return new GraphAnalysis(outgoing, incoming, roots, List.of(), true);
    }

    private static void addEdge(
            Map<String, Set<String>> outgoing,
            Map<String, Set<String>> incoming,
            String fromNodeId,
            String toNodeId) {
        outgoing.computeIfAbsent(fromNodeId, ignored -> new HashSet<>()).add(toNodeId);
        incoming.computeIfAbsent(toNodeId, ignored -> new HashSet<>()).add(fromNodeId);
    }

    private Set<String> findOrphanNodes(GraphAnalysis graph, List<NodeDefinitionInfo> nodes) {
        Set<String> orphanNodes = new HashSet<>();
        for (NodeDefinitionInfo node : nodes) {
            boolean hasIncoming = !graph.incoming().getOrDefault(node.nodeId(), Set.of()).isEmpty();
            boolean hasOutgoing = !graph.outgoing().getOrDefault(node.nodeId(), Set.of()).isEmpty();
            if (!hasIncoming && !hasOutgoing) {
                orphanNodes.add(node.nodeId());
            }
        }
        return orphanNodes;
    }

    private List<ValidationError> validateNodeConnectivity(GraphAnalysis graph, List<NodeDefinitionInfo> nodes) {
        List<ValidationError> errors = new ArrayList<>();
        Set<String> reachableNodes = new HashSet<>();
        Deque<String> queue = new ArrayDeque<>(graph.roots());

        // One multi-source traversal computes the union of reachability from every root.
        while (!queue.isEmpty()) {
            String current = queue.poll();
            if (!reachableNodes.add(current)) {
                continue;
            }
            queue.addAll(graph.outgoing().getOrDefault(current, Set.of()));
        }

        for (NodeDefinitionInfo node : nodes) {
            if (!reachableNodes.contains(node.nodeId()))
                errors.add(error("dag.unreachable", "Node is unreachable: " + node.nodeId(), node.nodeId()));
        }
        return errors;
    }

    private record DagMetrics(int depth, int width) { }

    private List<ValidationError> validateSizeConstraints(GraphAnalysis graph) {
        List<ValidationError> errors = new ArrayList<>();
        DagMetrics metrics = calculateDagMetrics(graph);

        if (metrics.depth() > getMaxDepth()) {
            errors.add(error("dag.depth-limit",
                    String.format("DAG depth (%d) exceeds maximum allowed depth (%d)",
                            metrics.depth(), getMaxDepth()),
                    "workflow"));
        }
        if (metrics.width() > getMaxWidth()) {
            errors.add(error("dag.width-limit",
                    String.format("DAG width (%d) exceeds maximum allowed width (%d)",
                            metrics.width(), getMaxWidth()),
                    "workflow"));
        }
        return errors;
    }

    /**
     * The compiler already supplies a deterministic topological order. A
     * single predecessor pass computes longest-path levels without another
     * Kahn traversal.
     */
    private DagMetrics calculateDagMetricsInCompiledOrder(GraphAnalysis graph) {
        Map<String, Integer> levels = new HashMap<>();
        Map<Integer, Integer> nodesPerLevel = new HashMap<>();
        int maxLevel = 0;

        for (String nodeId : graph.topologicalOrder()) {
            int level = 0;
            for (String predecessor : graph.incoming().getOrDefault(nodeId, Set.of())) {
                level = Math.max(level, levels.getOrDefault(predecessor, -1) + 1);
            }
            levels.put(nodeId, level);
            nodesPerLevel.merge(level, 1, Integer::sum);
            maxLevel = Math.max(maxLevel, level);
        }

        int width = nodesPerLevel.values().stream()
                .mapToInt(Integer::intValue)
                .max()
                .orElse(0);
        return new DagMetrics(levels.isEmpty() ? 0 : maxLevel + 1, width);
    }

    /**
     * Computes longest-path levels and maximum level width in one Kahn
     * topological traversal. Roots start at level zero; a shared descendant
     * is assigned the greatest level among all of its predecessors.
     */
    private DagMetrics calculateDagMetrics(GraphAnalysis graph) {
        if (!graph.topologicalOrder().isEmpty()) {
            return calculateDagMetricsInCompiledOrder(graph);
        }

        Map<String, Integer> remainingIncoming = new HashMap<>();
        Map<String, Integer> levels = new HashMap<>();
        Map<Integer, Integer> nodesPerLevel = new HashMap<>();
        Deque<String> ready = new ArrayDeque<>();

        graph.incoming().forEach((nodeId, predecessors) ->
                remainingIncoming.put(nodeId, predecessors.size()));

        for (String root : graph.roots()) {
            levels.put(root, 0);
            ready.offer(root);
        }

        int maxLevel = 0;
        int maxWidth = graph.roots().size();

        while (!ready.isEmpty()) {
            String current = ready.poll();
            int currentLevel = levels.get(current);

            for (String child : graph.outgoing().getOrDefault(current, Set.of())) {
                int childLevel = currentLevel + 1;
                levels.merge(child, childLevel, Math::max);
                int remaining = remainingIncoming.merge(child, -1, Integer::sum);
                if (remaining == 0) {
                    ready.offer(child);
                    maxLevel = Math.max(maxLevel, levels.get(child));
                }
            }
        }

        for (int level : levels.values()) {
            nodesPerLevel.merge(level, 1, Integer::sum);
        }
        maxWidth = Math.max(maxWidth, nodesPerLevel.values().stream()
                .mapToInt(Integer::intValue)
                .max()
                .orElse(0));

        // Depth has historically counted nodes, while width uses zero-based levels.
        return new DagMetrics(levels.isEmpty() ? 0 : maxLevel + 1, maxWidth);
    }

    /**
     * Finds a cycle without recursive calls, so validation remains safe for
     * workflows whose dependency chains are deeper than the JVM stack.
     *
     * The explicit DFS frames preserve the active path needed to report a
     * closed cycle (the first node is repeated at the end).
     */
    private List<String> findCyclePath(Map<String, Set<String>> adjacency) {
        Set<String> visited = new HashSet<>();
        Set<String> active = new HashSet<>();
        Map<String, Integer> pathIndexes = new HashMap<>();
        List<String> path = new ArrayList<>();
        Deque<DfsFrame> stack = new ArrayDeque<>();

        for (String startNode : adjacency.keySet()) {
            if (!visited.add(startNode)) {
                continue;
            }

            active.add(startNode);
            pathIndexes.put(startNode, 0);
            path.add(startNode);
            stack.push(new DfsFrame(
                    startNode,
                    adjacency.getOrDefault(startNode, Set.of()).iterator()));

            while (!stack.isEmpty()) {
                DfsFrame frame = stack.peek();
                if (!frame.neighbors().hasNext()) {
                    stack.pop();
                    active.remove(frame.nodeId());
                    pathIndexes.remove(frame.nodeId());
                    path.remove(path.size() - 1);
                    continue;
                }

                String neighbor = frame.neighbors().next();
                if (active.contains(neighbor)) {
                    Integer cycleStart = pathIndexes.get(neighbor);
                    if (cycleStart == null) {
                        continue;
                    }
                    List<String> cycle = new ArrayList<>(path.subList(cycleStart, path.size()));
                    cycle.add(neighbor);
                    return cycle;
                }

                if (visited.add(neighbor)) {
                    active.add(neighbor);
                    pathIndexes.put(neighbor, path.size());
                    path.add(neighbor);
                    stack.push(new DfsFrame(
                            neighbor,
                            adjacency.getOrDefault(neighbor, Set.of()).iterator()));
                }
            }
        }
        return null;
    }

    private record DfsFrame(String nodeId, Iterator<String> neighbors) {
    }

    private boolean isDagValidatorEnabled() {
        return config == null || config.isDagValidatorEnabled();
    }

    private boolean isAllowMultipleRoots() {
        return config != null && config.isAllowMultipleRoots();
    }

    private boolean isAllowOrphanNodes() {
        return config != null && config.isAllowOrphanNodes();
    }

    private int getMaxDepth() {
        return config == null ? 100 : config.getMaxDepth();
    }

    private int getMaxWidth() {
        return config == null ? 50 : config.getMaxWidth();
    }
}
