package tech.kayys.gamelan.sdk.client;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

class QueryRunsCursorBuilderTest {

    @Test
    void acceptsSupportedPageSizeBoundaries() {
        QueryRunsCursorBuilder builder = new QueryRunsCursorBuilder(mock(WorkflowRunClient.class));

        assertDoesNotThrow(() -> builder.size(1));
        assertDoesNotThrow(() -> builder.size(1000));
    }

    @Test
    void rejectsPageSizesOutsideSharedLimits() {
        QueryRunsCursorBuilder builder = new QueryRunsCursorBuilder(mock(WorkflowRunClient.class));

        assertThrows(IllegalArgumentException.class, () -> builder.size(0));
        assertThrows(IllegalArgumentException.class, () -> builder.size(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.size(1001));
    }
}
