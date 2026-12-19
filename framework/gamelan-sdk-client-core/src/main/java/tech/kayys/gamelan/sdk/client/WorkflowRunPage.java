package tech.kayys.gamelan.sdk.client;

import java.util.List;
import java.util.Objects;

import tech.kayys.gamelan.engine.run.RunResponse;

/**
 * A transport-neutral page of workflow runs.
 *
 * @param runs runs in the current page
 * @param nextCursor opaque continuation token; null when there are no more runs
 * @param hasMore whether another page is available
 */
public record WorkflowRunPage(List<RunResponse> runs, String nextCursor, boolean hasMore) {

    public WorkflowRunPage {
        runs = List.copyOf(Objects.requireNonNull(runs, "runs cannot be null"));
        if (hasMore && (nextCursor == null || nextCursor.isBlank())) {
            throw new IllegalArgumentException("nextCursor is required when hasMore is true");
        }
        if (!hasMore && nextCursor != null) {
            throw new IllegalArgumentException("nextCursor must be null when hasMore is false");
        }
    }
}
