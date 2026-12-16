package tech.kayys.gamelan.engine.repository;

import java.util.List;

/** A bounded page from the global due-wait scan. */
public record GlobalDueNodeWaitPage(
        List<DueNodeWait> waits,
        GlobalDueNodeWaitCursor nextCursor,
        boolean hasMore) {
    public GlobalDueNodeWaitPage {
        waits = waits == null ? List.of() : List.copyOf(waits);
        nextCursor = nextCursor == null ? GlobalDueNodeWaitCursor.start() : nextCursor;
    }
}
