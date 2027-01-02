package tech.kayys.gamelan.engine.repository;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Function;

import io.smallrye.mutiny.Uni;
import tech.kayys.gamelan.engine.callback.CallbackRegistration;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunSnapshot;

/**
 * ============================================================================
 * PERSISTENCE LAYER - Event Sourcing + Snapshots
 * ============================================================================
 *
 * Architecture:
 * - Event Store: Immutable append-only log of all events
 * - Snapshot Store: Materialized views for fast querying
 * - Optimistic Locking: Version-based concurrency control
 *
 * Pattern: CQRS (Command Query Responsibility Segregation)
 * - Commands write to event store
 * - Queries read from snapshot store
 * - Async projection from events to snapshots
 */

// ==================== REPOSITORY INTERFACE ====================

public interface WorkflowRunRepository {

    Uni<WorkflowRun> persist(WorkflowRun run);

    Uni<WorkflowRun> update(WorkflowRun run);

    Uni<WorkflowRun> findById(WorkflowRunId id);

    Uni<WorkflowRun> findById(WorkflowRunId id, TenantId tenantId);

    <T> Uni<T> withLock(WorkflowRunId runId, Function<WorkflowRun, Uni<T>> action);

    default <T> Uni<T> withLock(WorkflowRunId runId, TenantId tenantId, Function<WorkflowRun, Uni<T>> action) {
        Objects.requireNonNull(runId, "WorkflowRunId cannot be null");
        Objects.requireNonNull(tenantId, "TenantId cannot be null");
        Objects.requireNonNull(action, "Lock action cannot be null");

        return withLock(runId, run -> {
            if (run == null || !tenantId.equals(run.getTenantId())) {
                return Uni.createFrom().failure(
                        new NoSuchElementException("WorkflowRun not found: " + runId.value()));
            }
            return action.apply(run);
        });
    }

    /**
     * Executes a recovery mutation while atomically holding the exact, unexpired
     * recovery-lease generation. Implementations must fail closed when they cannot
     * enforce the lease at the same authoritative mutation boundary.
     */
    default <T> Uni<T> withRecoveryLeaseLock(
            WorkflowRunId runId,
            TenantId tenantId,
            WorkflowRecoveryLease lease,
            Function<WorkflowRun, Uni<T>> action) {
        Objects.requireNonNull(runId, "WorkflowRunId cannot be null");
        Objects.requireNonNull(tenantId, "TenantId cannot be null");
        Objects.requireNonNull(action, "Lock action cannot be null");
        if (lease == null || !lease.acquired() || lease.fencingToken() <= 0) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                    "A valid acquired recovery lease generation is required"));
        }
        return Uni.createFrom().failure(new UnsupportedOperationException(
                "This repository does not support atomic recovery-lease fencing"));
    }

    Uni<WorkflowRunSnapshot> snapshot(WorkflowRunId runId, TenantId tenantId);

    Uni<List<WorkflowRun>> query(
            TenantId tenantId,
            WorkflowDefinitionId definitionId,
            RunStatus status,
            int page,
            int size);

    /**
     * Keyset-based query for user-facing workflow-run listings.
     *
     * <p>Results use the stable {@code createdAt DESC, runId DESC} order.
     * Tenant and filters must be applied before the cursor predicate. The
     * default explicitly reports unsupported capability rather than falling
     * back to offset paging, which would not preserve cursor semantics.</p>
     */
    default Uni<WorkflowRunQueryPage> query(
            TenantId tenantId,
            WorkflowDefinitionId definitionId,
            RunStatus status,
            WorkflowRunQueryCursor cursor,
            int size) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                "Cursor-based workflow-run queries are not supported by this repository"));
    }

    /**
     * Paged running-run scan used by recovery sweepers.
     *
     * Implementations should prefer indexed status scans and stable paging. The
     * default keeps legacy/custom repositories source-compatible but means they
     * opt out of automatic recovery until implemented.
     */
    default Uni<List<WorkflowRun>> queryActiveRunsForRecovery(int page, int size) {
        return Uni.createFrom().item(List.of());
    }

    /**
     * Cursor-based active-run scan used by recovery sweepers.
     *
     * Implementations should prefer deterministic keyset scans over offset paging.
     * The default delegates to {@link #queryActiveRunsForRecovery(int, int)} so
     * existing repository implementations remain source-compatible.
     */
    default Uni<WorkflowRunRecoveryPage> scanActiveRunsForRecovery(WorkflowRunRecoveryCursor cursor, int size) {
        WorkflowRunRecoveryCursor safeCursor = cursor != null ? cursor : WorkflowRunRecoveryCursor.start();
        int safeSize = size > 0 ? size : 100;
        return queryActiveRunsForRecovery(safeCursor.page(), safeSize)
                .map(runs -> WorkflowRunRecoveryPage.offset(runs, safeCursor, safeSize));
    }

    /**
     * Finds due wait candidates for one tenant from a bounded page of active runs.
     *
     * <p>The page is over runs, not individual nodes. Returned rows are advisory
     * candidates only; callers must revalidate under {@link #withLock} before
     * expiring a wait. Implementations that do not support deadline scans remain
     * source-compatible and opt out by returning an empty list.</p>
     */
    default Uni<List<DueNodeWait>> queryDueNodeWaits(
            TenantId tenantId, Instant now, int page, int size) {
        return Uni.createFrom().item(List.of());
    }

    /**
     * Keyset scan of due waits for one tenant. The cursor advances by run ID,
     * not by candidate count, so processing a run cannot shift later pages.
     * Legacy repositories retain source compatibility through this fallback;
     * production adapters should override it.
     */
    default Uni<DueNodeWaitPage> scanDueNodeWaits(
            TenantId tenantId, Instant now, DueNodeWaitCursor cursor, int size) {
        // An offset-only adapter cannot safely implement a keyset scan.
        return Uni.createFrom().item(new DueNodeWaitPage(List.of(), cursor, false));
    }

    /**
     * Global keyset scan for recovery schedulers. Results are ordered by the
     * stable (tenant ID, run ID) tuple, so a host does not need to enumerate
     * tenants separately. Candidates still require locked revalidation.
     */
    default Uni<GlobalDueNodeWaitPage> scanDueNodeWaits(
            Instant now, GlobalDueNodeWaitCursor cursor, int size) {
        return Uni.createFrom().item(new GlobalDueNodeWaitPage(List.of(), cursor, false));
    }

    Uni<Long> countActiveRuns(TenantId tenantId);

    Uni<Void> storeToken(ExecutionToken token);

    Uni<Boolean> validateToken(ExecutionToken token);

    Uni<Void> storeCallback(CallbackRegistration callback);

    Uni<Boolean> validateCallback(WorkflowRunId runId, String token);

    default Uni<Boolean> validateCallback(WorkflowRunId runId, TenantId tenantId, String token) {
        return validateCallback(runId, token);
    }

    /**
     * Tenant-bound surgical update. Implementations must enforce tenant identity in
     * the authoritative update predicate; checking ownership in a preceding read is
     * not sufficient.
     */
    default Uni<Void> updateContextVariable(WorkflowRunId runId, TenantId tenantId, String key, Object value) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                "Tenant-bound context-variable updates are not supported by this repository"));
    }

    /**
     * Legacy unscoped JSONB context update retained for source compatibility.
     * New callers must use the tenant-bound overload.
     */
    @Deprecated(forRemoval = false)
    Uni<Void> updateContextVariable(WorkflowRunId runId, String key, Object value);

    /**
     * Tenant-bound surgical update. Implementations must enforce tenant identity in
     * the authoritative update predicate.
     */
    default Uni<Void> updateNodeExecution(
            WorkflowRunId runId,
            TenantId tenantId,
            tech.kayys.gamelan.engine.node.NodeId nodeId,
            tech.kayys.gamelan.engine.node.NodeExecutionSnapshot snapshot) {
        return Uni.createFrom().failure(new UnsupportedOperationException(
                "Tenant-bound node-execution updates are not supported by this repository"));
    }

    /**
     * Legacy unscoped update retained for source compatibility. New callers must use
     * the tenant-bound overload.
     */
    @Deprecated(forRemoval = false)
    Uni<Void> updateNodeExecution(WorkflowRunId runId, tech.kayys.gamelan.engine.node.NodeId nodeId, tech.kayys.gamelan.engine.node.NodeExecutionSnapshot snapshot);
}
