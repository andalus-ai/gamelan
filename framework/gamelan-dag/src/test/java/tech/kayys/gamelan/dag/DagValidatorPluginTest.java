package tech.kayys.gamelan.dag;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.plugin.PluginContext;
import tech.kayys.gamelan.engine.plugin.PluginMetadata;
import tech.kayys.gamelan.engine.plugin.ServiceRegistry;
import tech.kayys.gamelan.plugin.validator.WorkflowValidatorPlugin;

class DagValidatorPluginTest {

    @Test
    void dagConfigUsesFrameworkNeutralPluginContextProperties() {
        DagValidatorConfig config = DagValidatorConfig.from(new TestPluginContext(
                new TestServiceRegistry(),
                Map.of(
                        "gamelan.dag.validator.enabled", "false",
                        "gamelan.dag.validator.allowMultipleRoots", "true",
                        "gamelan.dag.validator.allowOrphanNodes", "true",
                        "gamelan.dag.validator.maxDepth", "8",
                        "gamelan.dag.validator.maxWidth", "12")));

        assertFalse(config.isDagValidatorEnabled());
        assertTrue(config.isAllowMultipleRoots());
        assertTrue(config.isAllowOrphanNodes());
        assertEquals(8, config.getMaxDepth());
        assertEquals(12, config.getMaxWidth());
    }

    @Test
    void dagConfigRejectsInvalidNumericLimits() {
        TestPluginContext context = new TestPluginContext(
                new TestServiceRegistry(),
                Map.of("gamelan.dag.validator.maxDepth", "not-a-number"));

        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> DagValidatorConfig.from(context));
    }

    @Test
    void detectsCycle() {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task")),
                List.of(
                        new TestTransition("A", "B"),
                        new TestTransition("B", "C"),
                        new TestTransition("C", "B")));

        List<WorkflowValidatorPlugin.ValidationError> errors = assertTimeoutPreemptively(
                Duration.ofSeconds(2),
                () -> plugin.validate(def));
        assertTrue(errors.stream().anyMatch(error -> "dag.cycle".equals(error.rule())));
        assertFalse(errors.stream().anyMatch(error ->
                "dag.depth-limit".equals(error.rule()) || "dag.width-limit".equals(error.rule())));
    }

    @Test
    void prefersExplicitExecutionDependenciesOverControlFlowTransitions() {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        WorkflowValidatorPlugin.WorkflowDefinitionInfo definition = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task")),
                List.of(
                        new TestTransition("A", "B"),
                        new TestTransition("B", "C"),
                        new TestTransition("C", "B"))) {
            @Override
            public boolean hasExplicitDependencies() {
                return true;
            }

            @Override
            public List<WorkflowValidatorPlugin.DependencyInfo> dependencies() {
                return List.of(
                        dependency("A", "B"),
                        dependency("B", "C"));
            }
        };

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(definition);

        assertFalse(errors.stream().anyMatch(error -> "dag.cycle".equals(error.rule())));
        assertFalse(errors.stream().anyMatch(error -> "dag.unreachable".equals(error.rule())));
    }

    @Test
    void prefersCanonicalCompiledTopologyAndSkipsDuplicateCycleTraversal() {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        WorkflowValidatorPlugin.WorkflowDefinitionInfo definition = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task")),
                List.of(
                        new TestTransition("A", "B"),
                        new TestTransition("B", "A"))) {
            @Override
            public java.util.Optional<WorkflowValidatorPlugin.DependencyTopology> dependencyTopology() {
                return java.util.Optional.of(new WorkflowValidatorPlugin.DependencyTopology(
                        Map.of(
                                "A", List.of(),
                                "B", List.of("A"),
                                "C", List.of("B")),
                        Map.of(
                                "A", List.of("B"),
                                "B", List.of("C"),
                                "C", List.of()),
                        List.of("A"),
                        List.of("A", "B", "C")));
            }
        };

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(definition);

        assertFalse(errors.stream().anyMatch(error -> "dag.cycle".equals(error.rule())));
        assertFalse(errors.stream().anyMatch(error -> "dag.unreachable".equals(error.rule())));
    }

    @Test
    void canonicalTopologyProducesSamePolicyMetricsAsLegacyAdjacency() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        plugin.initialize(new TestPluginContext(
                new TestServiceRegistry(),
                Map.of(
                        "gamelan.dag.validator.maxDepth", "2",
                        "gamelan.dag.validator.maxWidth", "1")));
        List<WorkflowValidatorPlugin.NodeDefinitionInfo> nodes = List.of(
                new TestNode("A", "task"),
                new TestNode("B", "task"),
                new TestNode("C", "task"),
                new TestNode("D", "task"));
        List<WorkflowValidatorPlugin.TransitionInfo> edges = List.of(
                new TestTransition("A", "B"),
                new TestTransition("A", "C"),
                new TestTransition("B", "D"),
                new TestTransition("C", "D"));
        WorkflowValidatorPlugin.WorkflowDefinitionInfo legacy = new TestDefinition(nodes, edges);
        WorkflowValidatorPlugin.WorkflowDefinitionInfo compiled = new TestDefinition(nodes, edges) {
            @Override
            public java.util.Optional<WorkflowValidatorPlugin.DependencyTopology> dependencyTopology() {
                return java.util.Optional.of(new WorkflowValidatorPlugin.DependencyTopology(
                        Map.of(
                                "A", List.of(),
                                "B", List.of("A"),
                                "C", List.of("A"),
                                "D", List.of("B", "C")),
                        Map.of(
                                "A", List.of("B", "C"),
                                "B", List.of("D"),
                                "C", List.of("D"),
                                "D", List.of()),
                        List.of("A"),
                        List.of("A", "B", "C", "D")));
            }
        };

        List<String> legacyRules = plugin.validate(legacy).stream()
                .map(WorkflowValidatorPlugin.ValidationError::rule).sorted().toList();
        List<String> compiledRules = plugin.validate(compiled).stream()
                .map(WorkflowValidatorPlugin.ValidationError::rule).sorted().toList();

        assertEquals(legacyRules, compiledRules);
        plugin.stop();
    }

    private static WorkflowValidatorPlugin.DependencyInfo dependency(String from, String to) {
        return new WorkflowValidatorPlugin.DependencyInfo() {
            @Override
            public String fromNodeId() {
                return from;
            }

            @Override
            public String toNodeId() {
                return to;
            }
        };
    }

    @Test
    void detectsDeepCycleWithoutUsingTheJvmCallStack() {
        int nodeCount = 20_000;
        List<WorkflowValidatorPlugin.NodeDefinitionInfo> nodes = new java.util.ArrayList<>(nodeCount);
        List<WorkflowValidatorPlugin.TransitionInfo> transitions = new java.util.ArrayList<>(nodeCount);
        for (int i = 0; i < nodeCount; i++) {
            nodes.add(new TestNode("N" + i, "task"));
            if (i > 0) {
                transitions.add(new TestTransition("N" + (i - 1), "N" + i));
            }
        }
        // Close a back edge in the middle of the long dependency chain.
        transitions.add(new TestTransition("N" + (nodeCount - 1), "N" + (nodeCount / 2)));

        WorkflowValidatorPlugin.WorkflowDefinitionInfo definition =
                new TestDefinition(nodes, transitions);
        DagValidatorPlugin plugin = new DagValidatorPlugin();

        List<WorkflowValidatorPlugin.ValidationError> errors = assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> plugin.validate(definition));

        WorkflowValidatorPlugin.ValidationError cycle = errors.stream()
                .filter(error -> "dag.cycle".equals(error.rule()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Expected a cycle validation error"));
        assertTrue(cycle.message().contains("N" + (nodeCount / 2)));
        assertTrue(cycle.message().contains("N" + (nodeCount - 1)));
    }

    @Test
    void detectsOrphan() {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task")),
                List.of());

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(def);
        assertTrue(errors.stream().anyMatch(error -> "dag.orphan".equals(error.rule())));
    }

    @Test
    void sharedDescendantsAreReachableFromMultipleRoots() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        plugin.initialize(new TestPluginContext(
                new TestServiceRegistry(),
                Map.of(
                        "gamelan.dag.validator.allowMultipleRoots", "true",
                        "gamelan.dag.validator.allowOrphanNodes", "true")));
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task")),
                List.of(
                        new TestTransition("A", "C"),
                        new TestTransition("B", "C")));

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(def);

        assertFalse(errors.stream().anyMatch(error -> "dag.unreachable".equals(error.rule())));
        plugin.stop();
    }

    @Test
    void analyzesMultipleRootsAndSharedDescendantsWithoutDuplicateReachabilityWork() {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task"),
                        new TestNode("D", "task")),
                List.of(
                        new TestTransition("A", "C"),
                        new TestTransition("B", "C"),
                        new TestTransition("C", "D")));

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(def);
        assertTrue(errors.stream().anyMatch(error -> "dag.multiple-roots".equals(error.rule())));
        assertFalse(errors.stream().anyMatch(error -> "dag.unreachable".equals(error.rule())));
        assertFalse(errors.stream().anyMatch(error -> "dag.orphan".equals(error.rule())));
    }

    @Test
    void calculatesLongestPathDepthAndMaximumLevelWidthInOnePass() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        plugin.initialize(new TestPluginContext(
                new TestServiceRegistry(),
                Map.of(
                        "gamelan.dag.validator.maxDepth", "3",
                        "gamelan.dag.validator.maxWidth", "1")));
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task"),
                        new TestNode("D", "task"),
                        new TestNode("E", "task")),
                List.of(
                        new TestTransition("A", "B"),
                        new TestTransition("A", "C"),
                        new TestTransition("B", "D"),
                        new TestTransition("C", "D"),
                        new TestTransition("D", "E")));

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(def);

        assertTrue(errors.stream().anyMatch(error -> "dag.depth-limit".equals(error.rule())
                && error.message().contains("(4)")));
        assertTrue(errors.stream().anyMatch(error -> "dag.width-limit".equals(error.rule())
                && error.message().contains("(2)")));
        plugin.stop();
    }

    @Test
    void calculatesDepthAndWidthAcrossMultipleRoots() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        plugin.initialize(new TestPluginContext(
                new TestServiceRegistry(),
                Map.of(
                        "gamelan.dag.validator.allowMultipleRoots", "true",
                        "gamelan.dag.validator.maxDepth", "1",
                        "gamelan.dag.validator.maxWidth", "1")));
        WorkflowValidatorPlugin.WorkflowDefinitionInfo def = new TestDefinition(
                List.of(
                        new TestNode("A", "task"),
                        new TestNode("B", "task"),
                        new TestNode("C", "task")),
                List.of(new TestTransition("A", "C"), new TestTransition("B", "C")));

        List<WorkflowValidatorPlugin.ValidationError> errors = plugin.validate(def);

        assertTrue(errors.stream().anyMatch(error -> "dag.depth-limit".equals(error.rule())
                && error.message().contains("(2)")));
        assertTrue(errors.stream().anyMatch(error -> "dag.width-limit".equals(error.rule())
                && error.message().contains("(2)")));
        plugin.stop();
    }

    @Test
    void registersSchedulerServiceOnInitialize() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry registry = new TestServiceRegistry();
        PluginContext context = new TestPluginContext(registry);

        plugin.initialize(context);

        Optional<DagSchedulerService> service = registry.getService(DagSchedulerService.class);
        assertTrue(service.isPresent());
        assertNotNull(service.get());

        plugin.stop();
        assertTrue(registry.getService(DagSchedulerService.class).isEmpty());
    }

    @Test
    void repeatedInitializeRetainsOwnershipUntilStop() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry registry = new TestServiceRegistry();
        PluginContext context = new TestPluginContext(registry);

        plugin.initialize(context);
        DagSchedulerService installed = registry.getService(DagSchedulerService.class).orElseThrow();
        plugin.initialize(context);

        assertSame(installed, registry.getService(DagSchedulerService.class).orElseThrow());

        plugin.stop();

        assertTrue(registry.getService(DagSchedulerService.class).isEmpty());
    }

    @Test
    void reinitializeOnDifferentRegistryReleasesOnlyPreviousOwnedService() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry firstRegistry = new TestServiceRegistry();
        TestServiceRegistry secondRegistry = new TestServiceRegistry();

        plugin.initialize(new TestPluginContext(firstRegistry));
        DagSchedulerService firstOwned = firstRegistry.getService(DagSchedulerService.class).orElseThrow();

        plugin.initialize(new TestPluginContext(secondRegistry));

        assertTrue(firstRegistry.getService(DagSchedulerService.class).isEmpty());
        assertNotSame(firstOwned, secondRegistry.getService(DagSchedulerService.class).orElseThrow());

        plugin.stop();

        assertTrue(secondRegistry.getService(DagSchedulerService.class).isEmpty());
    }

    @Test
    void reinitializeAfterHostReplacementDoesNotClaimOrRemoveHostService() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry registry = new TestServiceRegistry();

        plugin.initialize(new TestPluginContext(registry));
        DagSchedulerService hostReplacement = new DefaultDagSchedulerService();
        registry.registerService(DagSchedulerService.class, hostReplacement);
        plugin.initialize(new TestPluginContext(registry));
        plugin.stop();

        assertSame(hostReplacement, registry.getService(DagSchedulerService.class).orElseThrow());
    }

    @Test
    void stopPreservesSchedulerServiceOwnedByTheHost() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry registry = new TestServiceRegistry();
        DagSchedulerService hostScheduler = new DefaultDagSchedulerService();
        registry.registerService(DagSchedulerService.class, hostScheduler);

        plugin.initialize(new TestPluginContext(registry));
        plugin.stop();

        assertSame(hostScheduler, registry.getService(DagSchedulerService.class).orElseThrow());
    }

    @Test
    void stopPreservesHostReplacementOfPluginOwnedScheduler() throws Exception {
        DagValidatorPlugin plugin = new DagValidatorPlugin();
        TestServiceRegistry registry = new TestServiceRegistry();

        plugin.initialize(new TestPluginContext(registry));
        DagSchedulerService hostReplacement = new DefaultDagSchedulerService();
        registry.registerService(DagSchedulerService.class, hostReplacement);

        plugin.stop();

        assertSame(hostReplacement, registry.getService(DagSchedulerService.class).orElseThrow());
    }

    private static class TestDefinition implements WorkflowValidatorPlugin.WorkflowDefinitionInfo {
        private final List<WorkflowValidatorPlugin.NodeDefinitionInfo> nodes;
        private final List<WorkflowValidatorPlugin.TransitionInfo> transitions;

        TestDefinition(List<WorkflowValidatorPlugin.NodeDefinitionInfo> nodes, List<WorkflowValidatorPlugin.TransitionInfo> transitions) {
            this.nodes = nodes;
            this.transitions = transitions;
        }

        @Override
        public String definitionId() {
            return "test";
        }

        @Override
        public String name() {
            return "test";
        }

        @Override
        public String version() {
            return "1";
        }

        @Override
        public List<WorkflowValidatorPlugin.NodeDefinitionInfo> nodes() {
            return nodes;
        }

        @Override
        public List<WorkflowValidatorPlugin.TransitionInfo> transitions() {
            return transitions;
        }
    }

    private static class TestNode implements WorkflowValidatorPlugin.NodeDefinitionInfo {
        private final String id;
        private final String type;

        TestNode(String id, String type) {
            this.id = id;
            this.type = type;
        }

        @Override
        public String nodeId() {
            return id;
        }

        @Override
        public String nodeType() {
            return type;
        }

        @Override
        public Map<String, Object> configuration() {
            return Map.of();
        }
    }

    private static class TestTransition implements WorkflowValidatorPlugin.TransitionInfo {
        private final String from;
        private final String to;

        TestTransition(String from, String to) {
            this.from = from;
            this.to = to;
        }

        @Override
        public String fromNodeId() {
            return from;
        }

        @Override
        public String toNodeId() {
            return to;
        }

        @Override
        public String condition() {
            return null;
        }
    }

    private static class TestPluginContext implements PluginContext {
        private final ServiceRegistry serviceRegistry;
        private final Map<String, String> properties;

        TestPluginContext(ServiceRegistry serviceRegistry) {
            this(serviceRegistry, Map.of());
        }

        TestPluginContext(ServiceRegistry serviceRegistry, Map<String, String> properties) {
            this.serviceRegistry = serviceRegistry;
            this.properties = properties;
        }

        @Override
        public PluginMetadata getMetadata() {
            return null;
        }

        @Override
        public org.slf4j.Logger getLogger() {
            return null;
        }

        @Override
        public Optional<String> getProperty(String key) {
            return Optional.ofNullable(properties.get(key));
        }

        @Override
        public String getProperty(String key, String defaultValue) {
            return properties.getOrDefault(key, defaultValue);
        }

        @Override
        public Map<String, String> getAllProperties() {
            return properties;
        }

        @Override
        public ServiceRegistry getServiceRegistry() {
            return serviceRegistry;
        }

        @Override
        public tech.kayys.gamelan.engine.event.EventBus getEventBus() {
            return null;
        }

        @Override
        public String getDataDirectory() {
            return null;
        }

        @Override
        public tech.kayys.gamelan.engine.plugin.PluginRuntimeInfo runtimeInfo() {
            return null;
        }

        @Override
        public tech.kayys.gamelan.engine.config.Configuration config() {
            return null;
        }

        @Override
        public tech.kayys.gamelan.engine.event.EventPublisher eventPublisher() {
            return null;
        }

        @Override
        public tech.kayys.gamelan.engine.extension.ExtensionRegistry extensions() {
            return null;
        }
    }

    private static class TestServiceRegistry implements ServiceRegistry {
        private final Map<Class<?>, Object> services = new java.util.HashMap<>();

        @Override
        public <T> void registerService(Class<T> serviceType, T service) {
            services.put(serviceType, service);
        }

        @Override
        public <T> void unregisterService(Class<T> serviceType) {
            services.remove(serviceType);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> Optional<T> getService(Class<T> serviceType) {
            return Optional.ofNullable((T) services.get(serviceType));
        }

        @Override
        public boolean hasService(Class<?> serviceType) {
            return services.containsKey(serviceType);
        }
    }
}
