package tech.kayys.gamelan.runtime.resource;

import java.util.List;
import java.util.Objects;

import tech.kayys.gamelan.engine.run.RunResponse;

/**
 * Cursor-paginated workflow-run query response.
 *
 * @param runs returned workflow runs
 * @param nextCursor opaque continuation token, or {@code null} when exhausted
 * @param hasMore whether another page is available
 */
public record WorkflowRunCursorPageResponse(
        List<RunResponse> runs,
        String nextCursor,
        boolean hasMore) {

    public WorkflowRunCursorPageResponse {
        runs = List.copyOf(Objects.requireNonNull(runs, "runs cannot be null"));
        if (hasMore && (nextCursor == null || nextCursor.isBlank())) {
            throw new IllegalArgumentException("nextCursor is required when hasMore is true");
        }
        if (!hasMore && nextCursor != null) {
            throw new IllegalArgumentException("nextCursor must be null when hasMore is false");
        }
    }
}
