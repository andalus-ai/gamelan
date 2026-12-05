package tech.kayys.gamelan.dag;

import tech.kayys.gamelan.engine.plugin.PluginContext;

/**
 * Framework-neutral configuration for the optional DAG validator.
 *
 * <p>Configuration is supplied by the host through {@link PluginContext};
 * this module deliberately does not depend on MicroProfile Config or CDI.
 * A Quarkus host can expose application properties through its PluginContext
 * implementation, while embedded and standalone hosts can provide values
 * using the same SPI.</p>
 */
public final class DagValidatorConfig {

    public static final String PREFIX = "gamelan.dag.validator.";

    private final boolean dagValidatorEnabled;
    private final boolean allowMultipleRoots;
    private final boolean allowOrphanNodes;
    private final boolean enforceTopologicalOrdering;
    private final int maxDepth;
    private final int maxWidth;

    /**
     * Creates the historical default configuration for source compatibility.
     */
    public DagValidatorConfig() {
        this(true, false, false, true, 100, 50);
    }

    public DagValidatorConfig(
            boolean dagValidatorEnabled,
            boolean allowMultipleRoots,
            boolean allowOrphanNodes,
            boolean enforceTopologicalOrdering,
            int maxDepth,
            int maxWidth) {
        if (maxDepth < 1) {
            throw new IllegalArgumentException("gamelan.dag.validator.maxDepth must be at least 1");
        }
        if (maxWidth < 1) {
            throw new IllegalArgumentException("gamelan.dag.validator.maxWidth must be at least 1");
        }
        this.dagValidatorEnabled = dagValidatorEnabled;
        this.allowMultipleRoots = allowMultipleRoots;
        this.allowOrphanNodes = allowOrphanNodes;
        this.enforceTopologicalOrdering = enforceTopologicalOrdering;
        this.maxDepth = maxDepth;
        this.maxWidth = maxWidth;
    }

    public static DagValidatorConfig defaults() {
        return new DagValidatorConfig(true, false, false, true, 100, 50);
    }

    public static DagValidatorConfig from(PluginContext context) {
        if (context == null) {
            return defaults();
        }
        return new DagValidatorConfig(
                booleanProperty(context, "enabled", true),
                booleanProperty(context, "allowMultipleRoots", false),
                booleanProperty(context, "allowOrphanNodes", false),
                booleanProperty(context, "enforceTopologicalOrdering", true),
                intProperty(context, "maxDepth", 100),
                intProperty(context, "maxWidth", 50));
    }

    private static boolean booleanProperty(PluginContext context, String name, boolean defaultValue) {
        String value = context.getProperty(PREFIX + name, Boolean.toString(defaultValue));
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new IllegalArgumentException(PREFIX + name + " must be 'true' or 'false'");
    }

    private static int intProperty(PluginContext context, String name, int defaultValue) {
        String value = context.getProperty(PREFIX + name, Integer.toString(defaultValue));
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(PREFIX + name + " must be a positive integer", e);
        }
    }

    public boolean isDagValidatorEnabled() {
        return dagValidatorEnabled;
    }

    public boolean isAllowMultipleRoots() {
        return allowMultipleRoots;
    }

    public boolean isAllowOrphanNodes() {
        return allowOrphanNodes;
    }

    public boolean isEnforceTopologicalOrdering() {
        return enforceTopologicalOrdering;
    }

    public int getMaxDepth() {
        return maxDepth;
    }

    public int getMaxWidth() {
        return maxWidth;
    }
}
