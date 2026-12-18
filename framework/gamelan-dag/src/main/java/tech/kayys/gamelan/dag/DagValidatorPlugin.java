package tech.kayys.gamelan.dag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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
        config = DagValidatorConfig.from(context);
        serviceRegistry = context.getServiceRegistry();
        if (serviceRegistry != null && !serviceRegistry.hasService(DagSchedulerService.class)) {
            serviceRegistry.registerService(DagSchedulerService.class, new DefaultDagSchedulerService());
        }
    }

    @Override
    public void start() throws PluginException {
        // No-op for now
    }

    @Override
    public void stop() throws PluginException {
        if (serviceRegistry != null && serviceRegistry.hasService(DagSchedulerService.class)) {
            serviceRegistry.unregisterService(DagSchedulerService.class);
        }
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
        List<String> cyclePath = findCyclePath(adjacency);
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
            errors.addAll(validateSizeConstraints(adjacency, definition.nodes(), graph.roots()));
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
            Set<String> roots) {
    }

    /** Build both edge directions in one pass; predecessor sets retain the old
     * distinct-source semantics for duplicate transitions. */
    private GraphAnalysis analyzeGraph(WorkflowDefinitionInfo definition) {
        Map<String, Set<String>> outgoing = new HashMap<>();
        Map<String, Set<String>> incoming = new HashMap<>();
        for (NodeDefinitionInfo node : definition.nodes()) {
            incoming.put(node.nodeId(), new HashSet<>());
        }
        for (TransitionInfo transition : definition.transitions()) {
            outgoing.computeIfAbsent(transition.fromNodeId(), ignored -> new HashSet<>())
                    .add(transition.toNodeId());
            incoming.computeIfAbsent(transition.toNodeId(), ignored -> new HashSet<>())
                    .add(transition.fromNodeId());
        }
        Set<String> roots = new HashSet<>();
        for (NodeDefinitionInfo node : definition.nodes()) {
            if (incoming.getOrDefault(node.nodeId(), Set.of()).isEmpty()) {
                roots.add(node.nodeId());
            }
        }
        return new GraphAnalysis(outgoing, incoming, roots);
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
            if (!reachableNodes.contains(node.nodeId())) {
                errors.add(error("dag.unreachable", "Node is unreachable: " + node.nodeId(), node.nodeId()));
            }
        }
        return errors;
    }

    private List<ValidationError> validateSizeConstraints(
            Map<String, Set<String>> adjacency,
            List<NodeDefinitionInfo> nodes,
            Set<String> rootNodes) {
        List<ValidationError> errors = new ArrayList<>();

        // Calculate depth of the DAG
        int depth = calculateMaxDepth(adjacency, rootNodes);
        if (depth > getMaxDepth()) {
            errors.add(error("dag.depth-limit",
                String.format("DAG depth (%d) exceeds maximum allowed depth (%d)", depth, getMaxDepth()),
                "workflow"));
        }

        // Calculate width of the DAG (max number of nodes at any level)
        int width = calculateMaxWidth(adjacency, rootNodes);
        if (width > getMaxWidth()) {
            errors.add(error("dag.width-limit",
                String.format("DAG width (%d) exceeds maximum allowed width (%d)", width, getMaxWidth()),
                "workflow"));
        }

        return errors;
    }

    private int calculateMaxDepth(Map<String, Set<String>> adjacency, Set<String> rootNodes) {
        int maxDepth = 0;
        for (String rootNode : rootNodes) {
            maxDepth = Math.max(maxDepth, calculateDepthFromNode(rootNode, adjacency));
        }

        return maxDepth;
    }

    private int calculateDepthFromNode(String startNode, Map<String, Set<String>> adjacency) {
        Map<String, Integer> depths = new HashMap<>();
        Deque<String> queue = new ArrayDeque<>();
        queue.offer(startNode);
        depths.put(startNode, 1);

        while (!queue.isEmpty()) {
            String currentNode = queue.poll();
            int currentDepth = depths.get(currentNode);

            Set<String> children = adjacency.get(currentNode);
            if (children != null) {
                for (String child : children) {
                    int childDepth = Math.max(depths.getOrDefault(child, 0), currentDepth + 1);
                    depths.put(child, childDepth);
                    queue.offer(child);
                }
            }
        }

        return depths.values().stream().mapToInt(Integer::intValue).max().orElse(0);
    }

    private int calculateMaxWidth(Map<String, Set<String>> adjacency, Set<String> rootNodes) {
        // Track nodes at each depth level
        Map<Integer, Set<String>> levels = new HashMap<>();
        Deque<String> queue = new ArrayDeque<>();
        Map<String, Integer> nodeLevels = new HashMap<>();

        // Initialize root nodes at level 0
        for (String rootNode : rootNodes) {
            queue.offer(rootNode);
            nodeLevels.put(rootNode, 0);
            levels.computeIfAbsent(0, k -> new HashSet<>()).add(rootNode);
        }

        // BFS to assign levels to all nodes
        while (!queue.isEmpty()) {
            String currentNode = queue.poll();
            int currentLevel = nodeLevels.get(currentNode);

            Set<String> children = adjacency.get(currentNode);
            if (children != null) {
                for (String child : children) {
                    int childLevel = currentLevel + 1;
                    if (!nodeLevels.containsKey(child) || nodeLevels.get(child) < childLevel) {
                        nodeLevels.put(child, childLevel);
                        levels.computeIfAbsent(childLevel, k -> new HashSet<>()).add(child);
                        queue.offer(child);
                    }
                }
            }
        }

        // Find the maximum number of nodes at any level
        return levels.values().stream()
            .mapToInt(Set::size)
            .max()
            .orElse(0);
    }

    private Set<String> findReachableNodes(String startNode, Map<String, Set<String>> adjacency) {
        Set<String> visited = new HashSet<>();
        Deque<String> queue = new ArrayDeque<>();
        queue.offer(startNode);

        while (!queue.isEmpty()) {
            String currentNode = queue.poll();
            if (visited.contains(currentNode)) {
                continue;
            }

            visited.add(currentNode);

            Set<String> children = adjacency.get(currentNode);
            if (children != null) {
                for (String child : children) {
                    if (!visited.contains(child)) {
                        queue.offer(child);
                    }
                }
            }
        }

        return visited;
    }

    /**
     * Enhanced cycle detection that returns the actual cycle path for better error reporting
     */
    private List<String> findCyclePath(Map<String, Set<String>> adjacency) {
        Set<String> visited = new HashSet<>();
        Map<String, String> parent = new HashMap<>(); // To track parent of each node in DFS
        Map<String, Boolean> recStack = new HashMap<>(); // Recursion stack

        for (String nodeId : adjacency.keySet()) {
            if (!visited.contains(nodeId)) {
                List<String> cycle = findCycleDfs(nodeId, adjacency, visited, parent, recStack, new ArrayList<>());
                if (cycle != null && !cycle.isEmpty()) {
                    return cycle;
                }
            }
        }
        return null;
    }

    private List<String> findCycleDfs(String nodeId, Map<String, Set<String>> adjacency,
                                      Set<String> visited, Map<String, String> parent,
                                      Map<String, Boolean> recStack, List<String> path) {
        visited.add(nodeId);
        recStack.put(nodeId, true);
        path.add(nodeId);

        Set<String> neighbors = adjacency.getOrDefault(nodeId, Set.of());
        for (String neighbor : neighbors) {
            if (!visited.contains(neighbor)) {
                parent.put(neighbor, nodeId);
                List<String> cycle = findCycleDfs(neighbor, adjacency, visited, parent, recStack, path);
                if (cycle != null) {
                    return cycle;
                }
            } else if (recStack.getOrDefault(neighbor, false)) {
                // Found a back edge, indicating a cycle
                List<String> cycle = new ArrayList<>();
                int idx = path.indexOf(neighbor);
                if (idx != -1) {
                    cycle.addAll(path.subList(idx, path.size()));
                    cycle.add(neighbor); // Complete the cycle
                }
                return cycle;
            }
        }

        path.remove(path.size() - 1);
        recStack.put(nodeId, false);
        return null;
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
