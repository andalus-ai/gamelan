package tech.kayys.gamelan.sdk.client;

import io.smallrye.mutiny.Uni;

/**
 * Fluent builder for cursor-based workflow-run queries.
 */
public class QueryRunsCursorBuilder {

    private final WorkflowRunClient client;
    private String workflowId;
    private String status;
    private String cursor;
    private int size = 20;

    public QueryRunsCursorBuilder(WorkflowRunClient client) {
        this.client = client;
    }

    public QueryRunsCursorBuilder workflowId(String workflowId) {
        this.workflowId = workflowId;
        return this;
    }

    public QueryRunsCursorBuilder status(String status) {
        this.status = status;
        return this;
    }

    /**
     * Supplies the opaque continuation token returned by the previous page.
     * Leave unset for the first page.
     */
    public QueryRunsCursorBuilder cursor(String cursor) {
        this.cursor = cursor;
        return this;
    }

    public QueryRunsCursorBuilder size(int size) {
        this.size = size;
        return this;
    }

    public Uni<WorkflowRunPage> execute() {
        return client.queryRunsCursor(workflowId, status, cursor, size);
    }
}
