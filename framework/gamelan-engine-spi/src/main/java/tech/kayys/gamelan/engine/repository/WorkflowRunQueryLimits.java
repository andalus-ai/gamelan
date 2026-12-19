package tech.kayys.gamelan.engine.repository;

/**
 * Shared bounds for user-facing cursor-based workflow-run queries.
 *
 * <p>The upper bound matches the existing REST cursor endpoint contract and
 * prevents transports from accepting materially different page sizes.</p>
 */
public final class WorkflowRunQueryLimits {

    public static final int MIN_SIZE = 1;
    public static final int MAX_SIZE = 1000;

    private WorkflowRunQueryLimits() {
    }

    public static void validateSize(int size) {
        if (size < MIN_SIZE || size > MAX_SIZE) {
            throw new IllegalArgumentException(
                    "Workflow-run query size must be between " + MIN_SIZE + " and " + MAX_SIZE);
        }
    }
}
