package tech.kayys.gamelan.engine.repository;

import java.util.List;
import java.util.Objects;

/**
 * One page from a general cursor-based workflow-run query.
 *
 * <p>{@code nextCursor} is the position after the final returned run and is
 * present only when {@code hasMore} is true. This contract does not imply a
 * snapshot across requests: concurrent inserts or changes to filter membership
 * may affect later pages.</p>
 */
public record WorkflowRunQueryPage(
        List<tech.kayys.gamelan.engine.workflow.WorkflowRun> runs,
        WorkflowRunQueryCursor nextCursor,
        boolean hasMore) {

    public WorkflowRunQueryPage {
        runs = List.copyOf(Objects.requireNonNull(runs, "runs cannot be null"));
        if (hasMore && nextCursor == null) {
            throw new IllegalArgumentException("nextCursor is required when hasMore is true");
        }
        if (!hasMore && nextCursor != null) {
            throw new IllegalArgumentException("nextCursor must be null when hasMore is false");
        }
    }

    public static WorkflowRunQueryPage empty() {
        return new WorkflowRunQueryPage(List.of(), null, false);
    }
}
