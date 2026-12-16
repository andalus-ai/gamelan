package tech.kayys.gamelan.scheduler;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.SystemClock;
import tech.kayys.gamelan.engine.repository.DueNodeWait;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.workflow.WorkflowRunManager;

/**
 * Bounded recovery worker for persisted node-wait deadlines.
 *
 * <p>Repository results are candidates only. The run manager revalidates and
 * commits each timeout under the same run lock used by signal transitions.</p>
 */
@ApplicationScoped
public class NodeWaitDeadlineRecoveryService {

    @Inject
    WorkflowRunRepository runRepository;

    @Inject
    WorkflowRunManager runManager;

    @Inject
    SystemClock clock;

    public Uni<SweepResult> runBatch(DueNodeWaitCursor cursor, int runPageSize, int maxPages) {
        int safePageSize = runPageSize > 0 ? runPageSize : 100;
        int safeMaxPages = maxPages > 0 ? maxPages : 10;
        Instant scanTime = clock.now();
        DueNodeWaitCursor startCursor = cursor != null ? cursor : DueNodeWaitCursor.start();
        return scan(startCursor, scanTime, safePageSize, safeMaxPages, 0, 0);
    }

    private Uni<SweepResult> scan(
            DueNodeWaitCursor cursor,
            Instant scanTime,
            int pageSize,
            int remainingPages,
            int pagesScanned,
            int expiredCount) {
        return runRepository.scanDueNodeWaits(scanTime, cursor, pageSize)
                .flatMap(page -> processCandidates(page.waits(), 0, 0)
                        .flatMap(expiredThisPage -> {
                            int totalExpired = expiredCount + expiredThisPage;
                            int totalPages = pagesScanned + 1;
                            if (!page.hasMore()) {
                                return Uni.createFrom().item(new SweepResult(
                                        totalExpired, totalPages, DueNodeWaitCursor.start(), false));
                            }
                            if (remainingPages <= 1) {
                                if (page.nextCursor().equals(cursor)) {
                                    return Uni.createFrom().failure(new IllegalStateException(
                                            "Due-wait scan cursor did not advance while more pages remain"));
                                }
                                return Uni.createFrom().item(new SweepResult(
                                        totalExpired, totalPages, page.nextCursor(), true));
                            }
                            if (page.nextCursor().equals(cursor)) {
                                return Uni.createFrom().failure(new IllegalStateException(
                                        "Due-wait scan cursor did not advance while more pages remain"));
                            }
                            return scan(
                                    page.nextCursor(),
                                    scanTime,
                                    pageSize,
                                    remainingPages - 1,
                                    totalPages,
                                    totalExpired);
                        }));
    }

    private Uni<Integer> processCandidates(List<DueNodeWait> candidates, int index, int expiredCount) {
        if (index >= candidates.size()) {
            return Uni.createFrom().item(expiredCount);
        }
        DueNodeWait candidate = Objects.requireNonNull(candidates.get(index), "Due wait candidate cannot be null");
        return runManager.expireWaitingNode(candidate, clock.now())
                .flatMap(expired -> processCandidates(
                        candidates, index + 1, expiredCount + (Boolean.TRUE.equals(expired) ? 1 : 0)));
    }

    public record SweepResult(
            int expiredWaits,
            int pagesScanned,
            DueNodeWaitCursor nextCursor,
            boolean hasMore) {
    }
}
