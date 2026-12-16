package tech.kayys.gamelan.engine.repository;

import java.util.List;

/** A bounded due-wait scan page. The cursor advances by the last run scanned,
 * including runs that contain no due waits. */
public record DueNodeWaitPage(List<DueNodeWait> waits, DueNodeWaitCursor nextCursor, boolean hasMore) {
    public DueNodeWaitPage {
        waits = waits == null ? List.of() : List.copyOf(waits);
        nextCursor = nextCursor == null ? DueNodeWaitCursor.start() : nextCursor;
    }

    public static DueNodeWaitPage keyset(List<DueNodeWait> waits, String lastScannedRunId, boolean hasMore) {
        return new DueNodeWaitPage(waits, new DueNodeWaitCursor(lastScannedRunId), hasMore);
    }
}
