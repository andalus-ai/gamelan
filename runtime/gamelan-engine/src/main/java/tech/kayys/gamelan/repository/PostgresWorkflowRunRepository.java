package tech.kayys.gamelan.repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import io.quarkus.hibernate.reactive.panache.Panache;
import io.quarkus.hibernate.reactive.panache.PanacheRepositoryBase;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.LockModeType;
import jakarta.persistence.OptimisticLockException;

import tech.kayys.gamelan.domain.WorkflowRunEntity;
import tech.kayys.gamelan.engine.callback.CallbackRegistration;
import tech.kayys.gamelan.engine.execution.BearerTokenHash;
import tech.kayys.gamelan.engine.execution.ExecutionToken;
import tech.kayys.gamelan.engine.execution.ExecutionTokenHash;
import tech.kayys.gamelan.engine.node.NodeExecutionSnapshot;
import tech.kayys.gamelan.engine.repository.WorkflowDefinitionRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunRecoveryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunRecoveryPage;
import tech.kayys.gamelan.engine.run.RunStatus;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinitionId;
import tech.kayys.gamelan.engine.workflow.WorkflowRun;
import tech.kayys.gamelan.engine.workflow.WorkflowRunId;
import tech.kayys.gamelan.engine.workflow.WorkflowRunSnapshot;
import tech.kayys.gamelan.engine.repository.DueNodeWait;
import tech.kayys.gamelan.engine.repository.DueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.DueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitCursor;
import tech.kayys.gamelan.engine.repository.GlobalDueNodeWaitPage;
import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryCursor;
import tech.kayys.gamelan.engine.repository.WorkflowRunQueryPage;

@ApplicationScoped
@jakarta.enterprise.inject.Alternative
@io.quarkus.arc.properties.IfBuildProperty(name = "quarkus.datasource.db-kind", stringValue = "postgresql")
@io.quarkus.arc.properties.IfBuildProperty(name = "gamelan.workflow.persistence.store", stringValue = "postgres", enableIfMissing = true)
public class PostgresWorkflowRunRepository implements WorkflowRunRepository,
                PanacheRepositoryBase<WorkflowRunEntity, String> {

        private static final Logger LOG = LoggerFactory.getLogger(PostgresWorkflowRunRepository.class);

        /**
         * The Vert.x PostgreSQL client binds a {@code timestamptz} parameter only as an
         * {@link OffsetDateTime}; a plain {@link Instant} fails with "can not be coerced".
         */
        private static OffsetDateTime timestamptz(Instant value) {
                return value == null ? null : OffsetDateTime.ofInstant(value, ZoneOffset.UTC);
        }

        @Inject
        ObjectMapper objectMapper;

        private volatile ObjectMapper isoObjectMapper;

        /**
         * A copy of the injected mapper that writes dates and durations as ISO-8601 text. The
         * surgical {@code jsonb_set} updates store values inside an existing document, and a
         * numeric epoch such as {@code 1798365877.691970023} comes back from the Vert.x JSON
         * read path with only microsecond precision, while a string token keeps every digit.
         * Readers accept both forms. Created on first use because the injected mapper is
         * assigned after construction.
         */
        private ObjectMapper isoObjectMapper() {
                ObjectMapper mapper = isoObjectMapper;
                if (mapper == null) {
                        mapper = objectMapper.copy()
                                        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                                        .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
                        isoObjectMapper = mapper;
                }
                return mapper;
        }

        @Inject
        Pool pgPool;

        @Inject
        WorkflowDefinitionRepository definitionRepository;

        @Override
        public Uni<WorkflowRun> persist(WorkflowRun run) {
                WorkflowRunEntity entity = WorkflowRunEntityMapper.toEntity(run);
                // A new run has an assigned id and the domain's initial revision 0. With a non-null @Version
                // Hibernate treats the entity as detached and rejects persist ("detached entity passed to
                // persist"); clear it so the entity is transient and the insert seeds the version.
                entity.setPersistenceRevision(null);
                return Panache.withTransaction(() -> persist(entity))
                                .map(saved -> run)
                                .onFailure()
                                .invoke(throwable -> LOG.error("Failed to persist workflow run: {}",
                                                run.getId().value(), throwable));
        }

        @Override
        public Uni<WorkflowRun> update(WorkflowRun run) {
                WorkflowRunEntity snapshot = WorkflowRunEntityMapper.toEntity(run);
                return Panache.withTransaction(() -> getSession()
                                .flatMap(session -> session.find(WorkflowRunEntity.class, snapshot.getRunId())
                                                .flatMap(persisted -> {
                                                        if (persisted == null) {
                                                                return Uni.createFrom().failure(new NoSuchElementException(
                                                                                "WorkflowRun not found: " + snapshot.getRunId()));
                                                        }
                                                        if (!snapshot.getTenantId().equals(persisted.getTenantId())) {
                                                                return Uni.createFrom().failure(new NoSuchElementException(
                                                                                "WorkflowRun not found for tenant: " + snapshot.getRunId()));
                                                        }
                                                        Long expectedRevision = snapshot.getPersistenceRevision();
                                                        Long actualRevision = persisted.getPersistenceRevision();
                                                        if (expectedRevision == null || !expectedRevision.equals(actualRevision)) {
                                                                return Uni.createFrom().failure(new OptimisticLockException(
                                                                                "WorkflowRun snapshot revision is stale: "
                                                                                                + snapshot.getRunId()));
                                                        }

                                                        // Update the managed entity in place. Avoid detached merge:
                                                        // Hibernate Reactive's merge listener path is incompatible
                                                        // with the current Quarkus 4 validation listener chain.
                                                        persisted.setDefinitionId(snapshot.getDefinitionId());
                                                        persisted.setDefinitionVersion(snapshot.getDefinitionVersion());
                                                        persisted.setStatus(snapshot.getStatus());
                                                        persisted.setContextVariables(snapshot.getContextVariables());
                                                        persisted.setNodeExecutions(snapshot.getNodeExecutions());
                                                        persisted.setExecutionPath(snapshot.getExecutionPath());
                                                        persisted.setSuspensionInfo(snapshot.getSuspensionInfo());
                                                        persisted.setPendingSignals(snapshot.getPendingSignals());
                                                        persisted.setCompensationState(snapshot.getCompensationState());
                                                        persisted.setCreatedAt(snapshot.getCreatedAt());
                                                        persisted.setStartedAt(snapshot.getStartedAt());
                                                        persisted.setCompletedAt(snapshot.getCompletedAt());
                                                        persisted.setLastUpdatedAt(snapshot.getLastUpdatedAt());
                                                        persisted.setEventSequence(snapshot.getEventSequence());

                                                        return session.flush()
                                                                        .replaceWith(persisted)
                                                                        .invoke(updated -> {
                                                                                if (updated.getPersistenceRevision() == null) {
                                                                                        throw new IllegalStateException(
                                                                                                        "Persisted workflow run has no optimistic revision");
                                                                                }
                                                                                run.markSnapshotPersisted(updated.getPersistenceRevision());
                                                                        });
                                                })))
                                .map(updated -> run);
        }

        @Override
        public <T> Uni<T> withLock(WorkflowRunId runId, Function<WorkflowRun, Uni<T>> action) {
                return Panache.withTransaction(() -> find("runId", runId.value())
                                .withLock(LockModeType.PESSIMISTIC_WRITE)
                                .firstResult()
                                .flatMap(entity -> {
                                        if (entity == null) {
                                                return Uni.createFrom().failure(new NoSuchElementException(
                                                                "WorkflowRun not found: " + runId.value()));
                                        }
                                        // We must map it to domain, executing action, and then likely forcing update if
                                        // changed?
                                        // The action returns Uni<T>. If action modifies the domain object and calls
                                        // repository.update, that's fine.
                                        // But here we just pass the domain object.
                                        return toDomain(entity).flatMap(run -> action.apply(run));
                                }));
        }

        @Override
        public <T> Uni<T> withLock(WorkflowRunId runId, TenantId tenantId, Function<WorkflowRun, Uni<T>> action) {
                return Panache.withTransaction(() -> find("runId = ?1 and tenantId = ?2", runId.value(),
                                tenantId.value())
                                .withLock(LockModeType.PESSIMISTIC_WRITE)
                                .firstResult()
                                .flatMap(entity -> {
                                        if (entity == null) {
                                                return Uni.createFrom().failure(new NoSuchElementException(
                                                                "WorkflowRun not found: " + runId.value()));
                                        }
                                        return toDomain(entity).flatMap(run -> action.apply(run));
                                }));
        }

        @Override
        public <T> Uni<T> withRecoveryLeaseLock(
                        WorkflowRunId runId,
                        TenantId tenantId,
                        tech.kayys.gamelan.engine.repository.WorkflowRecoveryLease lease,
                        Function<WorkflowRun, Uni<T>> action) {
                if (lease == null || !lease.acquired() || lease.fencingToken() <= 0) {
                        return Uni.createFrom().failure(new IllegalArgumentException(
                                        "A valid acquired recovery lease generation is required"));
                }
                return Panache.withTransaction(() -> getSession().flatMap(session ->
                                session.createNativeQuery("""
                                        SELECT 1
                                        FROM workflow_recovery_leases
                                        WHERE lease_name = ?1
                                          AND owner_id = ?2
                                          AND fencing_token = ?3
                                          AND expires_at > clock_timestamp()
                                        FOR UPDATE
                                        """)
                                        .setParameter(1, lease.leaseName())
                                        .setParameter(2, lease.ownerId())
                                        .setParameter(3, lease.fencingToken())
                                        .getResultList()
                                        .flatMap(leaseRows -> {
                                                if (leaseRows == null || leaseRows.isEmpty()) {
                                                        return Uni.createFrom().failure(new IllegalStateException(
                                                                        "Recovery lease generation is no longer current"));
                                                }
                                                return find("runId = ?1 and tenantId = ?2",
                                                                runId.value(), tenantId.value())
                                                                .withLock(LockModeType.PESSIMISTIC_WRITE)
                                                                .firstResult()
                                                                .flatMap(entity -> {
                                                                        if (entity == null) {
                                                                                return Uni.createFrom().failure(
                                                                                                new NoSuchElementException(
                                                                                                                "WorkflowRun not found: " + runId.value()));
                                                                        }
                                                                        return toDomain(entity).flatMap(run -> action.apply(run));
                                                                });
                                        })));
        }

        @Override
        public Uni<WorkflowRunSnapshot> snapshot(WorkflowRunId runId, TenantId tenantId) {
                // Minimal implementation
                return findById(runId, tenantId).map(run -> {
                        if (run == null)
                                return null;
                        return run.createSnapshot();
                });
        }

        @Override
        public Uni<WorkflowRun> findById(WorkflowRunId id) {
                return Panache.withSession(() -> find("runId", id.value())
                                .firstResult()
                                .flatMap(this::toDomain));
        }

        @Override
        public Uni<WorkflowRun> findById(WorkflowRunId id, TenantId tenantId) {
                return Panache.withSession(() -> find("runId = ?1 and tenantId = ?2", id.value(), tenantId.value())
                                .firstResult()
                                .flatMap(this::toDomain));
        }

        @Override
        public Uni<List<WorkflowRun>> query(
                        TenantId tenantId,
                        WorkflowDefinitionId definitionId,
                        RunStatus status,
                        int page,
                        int size) {

                StringBuilder query = new StringBuilder("tenantId = ?1");
                List<Object> params = new ArrayList<>();
                params.add(tenantId.value());

                if (definitionId != null) {
                        query.append(" and definitionId = ?").append(params.size() + 1);
                        params.add(definitionId.value());
                }

                if (status != null) {
                        query.append(" and status = ?").append(params.size() + 1);
                        params.add(status);
                }

                return Panache.withSession(() -> find(query.toString(), params.toArray())
                                .page(page, size)
                                .list()
                                .flatMap(this::toDomains));
        }

        @Override
        public Uni<WorkflowRunQueryPage> query(
                        TenantId tenantId,
                        WorkflowDefinitionId definitionId,
                        RunStatus status,
                        WorkflowRunQueryCursor cursor,
                        int size) {
                if (tenantId == null || size <= 0) {
                        return Uni.createFrom().failure(new IllegalArgumentException(
                                        "Tenant is required and size must be positive"));
                }

                StringBuilder query = new StringBuilder("tenantId = ?1");
                List<Object> params = new ArrayList<>();
                params.add(tenantId.value());

                if (definitionId != null) {
                        query.append(" and definitionId = ?").append(params.size() + 1);
                        params.add(definitionId.value());
                }

                if (status != null) {
                        query.append(" and status = ?").append(params.size() + 1);
                        params.add(status);
                }

                if (cursor != null) {
                        query.append(" and (createdAt < ?").append(params.size() + 1)
                                        .append(" or (createdAt = ?").append(params.size() + 1)
                                        .append(" and runId < ?").append(params.size() + 2).append("))");
                        params.add(cursor.afterCreatedAt());
                        params.add(cursor.afterRunId());
                }

                return Panache.withSession(() -> find(query.append(" order by createdAt desc, runId desc").toString(), params.toArray())
                                .page(0, size + 1)
                                .list()
                                .flatMap(this::toDomains)
                                .map(runs -> {
                                        boolean hasMore = runs.size() > size;
                                        List<WorkflowRun> page = hasMore ? runs.subList(0, size) : runs;
                                        WorkflowRunQueryCursor next = hasMore
                                                        ? new WorkflowRunQueryCursor(
                                                                        page.getLast().getCreatedAt(),
                                                                        page.getLast().getId().value())
                                                        : null;
                                        return new WorkflowRunQueryPage(page, next, hasMore);
                                }));
        }

        @Override
        public Uni<List<WorkflowRun>> queryActiveRunsForRecovery(int page, int size) {
                int safePage = Math.max(0, page);
                int safeSize = size > 0 ? size : 100;
                return Panache.withSession(() -> find("status in ?1 order by runId", RunStatus.activeStatuses())
                                .page(safePage, safeSize)
                                .list()
                                .flatMap(this::toDomains));
        }

        @Override
        public Uni<WorkflowRunRecoveryPage> scanActiveRunsForRecovery(WorkflowRunRecoveryCursor cursor, int size) {
                WorkflowRunRecoveryCursor safeCursor = cursor != null ? cursor : WorkflowRunRecoveryCursor.start();
                int safeSize = size > 0 ? size : 100;
                return Panache.withSession(() -> {
                        Uni<List<WorkflowRunEntity>> page = safeCursor.hasAfterRunId()
                                        ? find("status in ?1 and runId > ?2 order by runId",
                                                        RunStatus.activeStatuses(),
                                                        safeCursor.afterRunId())
                                                        .page(0, safeSize + 1)
                                                        .list()
                                        : find("status in ?1 order by runId", RunStatus.activeStatuses())
                                                        .page(0, safeSize + 1)
                                                        .list();
                        return page.flatMap(this::toDomains)
                                        .map(runs -> WorkflowRunRecoveryPage.keyset(runs, safeSize));
                });
        }

        @Override
        public Uni<List<DueNodeWait>> queryDueNodeWaits(TenantId tenantId, Instant now, int page, int size) {
                if (tenantId == null || now == null) {
                        return Uni.createFrom().failure(
                                        new IllegalArgumentException("Tenant and current time are required"));
                }
                int safePage = Math.max(0, page);
                int safeSize = size > 0 ? size : 100;
                return Panache.withSession(() -> find("tenantId = ?1 and status in ?2 order by runId",
                                tenantId.value(), RunStatus.activeStatuses())
                                .page(safePage, safeSize)
                                .list()
                                .map(entities -> entities.stream()
                                                .flatMap(entity -> DueNodeWait.fromSnapshots(
                                                                tenantId,
                                                                WorkflowRunId.of(entity.getRunId()),
                                                                entity.getNodeExecutions(),
                                                                now).stream())
                                                .toList()));
        }

        @Override
        public Uni<DueNodeWaitPage> scanDueNodeWaits(
                        TenantId tenantId, Instant now, DueNodeWaitCursor cursor, int size) {
                if (tenantId == null || now == null) {
                        return Uni.createFrom().failure(
                                        new IllegalArgumentException("Tenant and current time are required"));
                }
                DueNodeWaitCursor safeCursor = cursor != null ? cursor : DueNodeWaitCursor.start();
                int safeSize = size > 0 ? size : 100;
                return Panache.withSession(() -> {
                Uni<List<WorkflowRunEntity>> query = safeCursor.hasAfterRunId()
                                ? find("tenantId = ?1 and status in ?2 and runId > ?3 order by runId",
                                                tenantId.value(), RunStatus.activeStatuses(), safeCursor.afterRunId())
                                                .page(0, safeSize + 1).list()
                                : find("tenantId = ?1 and status in ?2 order by runId",
                                                tenantId.value(), RunStatus.activeStatuses())
                                                .page(0, safeSize + 1).list();
                return query.map(entities -> {
                        boolean hasMore = entities.size() > safeSize;
                        List<WorkflowRunEntity> scanned = hasMore
                                        ? entities.subList(0, safeSize)
                                        : entities;
                        List<DueNodeWait> waits = scanned.stream()
                                        .flatMap(entity -> DueNodeWait.fromSnapshots(
                                                        tenantId,
                                                        WorkflowRunId.of(entity.getRunId()),
                                                        entity.getNodeExecutions(),
                                                        now).stream())
                                        .toList();
                        String lastRunId = scanned.isEmpty()
                                        ? safeCursor.afterRunId()
                                        : scanned.getLast().getRunId();
                        return DueNodeWaitPage.keyset(waits, lastRunId, hasMore);
                });
                });
        }

        @Override
        public Uni<GlobalDueNodeWaitPage> scanDueNodeWaits(
                        Instant now, GlobalDueNodeWaitCursor cursor, int size) {
                if (now == null) {
                        return Uni.createFrom().failure(
                                        new IllegalArgumentException("Current time is required"));
                }
                GlobalDueNodeWaitCursor safeCursor = cursor != null ? cursor : GlobalDueNodeWaitCursor.start();
                int safeSize = size > 0 ? size : 100;
                return Panache.withSession(() -> {
                Uni<List<WorkflowRunEntity>> query = safeCursor.hasPosition()
                                ? find("(tenantId > ?1 or (tenantId = ?1 and runId > ?2)) and status in ?3 order by tenantId, runId",
                                                safeCursor.afterTenantId(), safeCursor.afterRunId(),
                                                RunStatus.activeStatuses())
                                                .page(0, safeSize + 1).list()
                                : find("status in ?1 order by tenantId, runId",
                                                RunStatus.activeStatuses())
                                                .page(0, safeSize + 1).list();
                return query.map(entities -> {
                        boolean hasMore = entities.size() > safeSize;
                        List<WorkflowRunEntity> scanned = hasMore
                                        ? entities.subList(0, safeSize)
                                        : entities;
                        List<DueNodeWait> waits = scanned.stream()
                                        .flatMap(entity -> DueNodeWait.fromSnapshots(
                                                        TenantId.of(entity.getTenantId()),
                                                        WorkflowRunId.of(entity.getRunId()),
                                                        entity.getNodeExecutions(),
                                                        now).stream())
                                        .toList();
                        GlobalDueNodeWaitCursor next = scanned.isEmpty()
                                        ? safeCursor
                                        : new GlobalDueNodeWaitCursor(
                                                        scanned.getLast().getTenantId(),
                                                        scanned.getLast().getRunId());
                        return new GlobalDueNodeWaitPage(waits, next, hasMore);
                });
                });
        }

        @Override
        public Uni<Long> countActiveRuns(TenantId tenantId) {
                return Panache.withSession(() -> count("tenantId = ?1 and status in ?2",
                                tenantId.value(),
                                RunStatus.activeStatuses()));
        }

        @Override
        public Uni<Void> storeToken(ExecutionToken token) {
                String tenantId = token.tenantId() != null ? token.tenantId().value() : null;
                String sql = """
                                INSERT INTO execution_tokens
                                (token_hash, run_id, tenant_id, node_id, attempt, expires_at, created_at)
                                VALUES ($1, $2, $3, $4, $5, $6, $7)
                                ON CONFLICT (token_hash) DO NOTHING
                                """;

                return pgPool.preparedQuery(sql)
                                .execute(Tuple.tuple()
                                                .addValue(ExecutionTokenHash.sha256(token.value()))
                                                .addValue(token.runId().value())
                                                .addValue(tenantId)
                                                .addValue(token.nodeId().value())
                                                .addValue(token.attempt())
                                                .addValue(timestamptz(token.expiresAt()))
                                                .addValue(timestamptz(Instant.now())))
                                .replaceWithVoid();
        }

        @Override
        public Uni<Boolean> validateToken(ExecutionToken token) {
                if (token == null) {
                        return Uni.createFrom().item(false);
                }

                String sql = """
                                SELECT EXISTS(
                                    SELECT 1 FROM execution_tokens
                                    WHERE token_hash = $1
                                    AND run_id = $2
                                    AND node_id = $3
                                    AND attempt = $4
                                    AND (tenant_id IS NULL OR tenant_id = $5)
                                    AND expires_at > $6
                                )
                                """;

                return pgPool.preparedQuery(sql)
                                .execute(Tuple.of(
                                                ExecutionTokenHash.sha256(token.value()),
                                                token.runId().value(),
                                                token.nodeId().value(),
                                                token.attempt(),
                                                token.tenantId() != null ? token.tenantId().value() : null,
                                                timestamptz(Instant.now())))
                                .map(RowSet::iterator)
                                .map(iter -> iter.hasNext() && iter.next().getBoolean(0));
        }

        @Override
        public Uni<Void> storeCallback(CallbackRegistration callback) {
                String tenantId = callback.tenantId() != null ? callback.tenantId().value() : null;
                String sql = """
                                INSERT INTO workflow_callbacks
                                (callback_token_hash, run_id, tenant_id, node_id, callback_url, expires_at, created_at)
                                VALUES ($1, $2, $3, $4, $5, $6, $7)
                                """;

                return pgPool.preparedQuery(sql)
                                .execute(Tuple.tuple()
                                                .addValue(BearerTokenHash.sha256(callback.callbackToken()))
                                                .addValue(callback.runId().value())
                                                .addValue(tenantId)
                                                .addValue(callback.nodeId().value())
                                                .addValue(callback.callbackUrl())
                                                .addValue(timestamptz(callback.expiresAt()))
                                                .addValue(timestamptz(Instant.now())))
                                .replaceWithVoid();
        }

        @Override
        public Uni<Boolean> validateCallback(WorkflowRunId runId, String token) {
                if (runId == null || token == null || token.isBlank()) {
                        return Uni.createFrom().item(false);
                }

                String sql = """
                                SELECT EXISTS(
                                    SELECT 1 FROM workflow_callbacks
                                    WHERE run_id = $1
                                    AND callback_token_hash = $2
                                    AND expires_at > $3
                                )
                                """;

                return pgPool.preparedQuery(sql)
                                .execute(Tuple.of(runId.value(), BearerTokenHash.sha256(token), timestamptz(Instant.now())))
                                .map(RowSet::iterator)
                                .map(iter -> iter.hasNext() && iter.next().getBoolean(0));
        }

        @Override
        public Uni<Boolean> validateCallback(WorkflowRunId runId, TenantId tenantId, String token) {
                if (runId == null || token == null || token.isBlank()) {
                        return Uni.createFrom().item(false);
                }

                String sql = """
                                SELECT EXISTS(
                                    SELECT 1 FROM workflow_callbacks
                                    WHERE run_id = $1
                                    AND callback_token_hash = $2
                                    AND (tenant_id IS NULL OR tenant_id = $3)
                                    AND expires_at > $4
                                )
                                """;

                return pgPool.preparedQuery(sql)
                                .execute(Tuple.of(
                                                runId.value(),
                                                BearerTokenHash.sha256(token),
                                                tenantId != null ? tenantId.value() : null,
                                                timestamptz(Instant.now())))
                                .map(RowSet::iterator)
                                .map(iter -> iter.hasNext() && iter.next().getBoolean(0));
        }

        @Override
        public Uni<Void> updateContextVariable(WorkflowRunId runId, TenantId tenantId, String key, Object value) {
                if (runId == null || tenantId == null || key == null || key.isBlank()) {
                        return Uni.createFrom().failure(new IllegalArgumentException("Run, tenant, and non-blank context key are required"));
                }
                String sql = """
                                UPDATE workflow_runs
                                SET context_variables = jsonb_set(
                                    COALESCE(context_variables, '{}'::jsonb),
                                    ARRAY[$1],
                                    $2::text::jsonb,
                                    true
                                ),
                                last_updated_at = NOW()
                                WHERE run_id = $3 AND tenant_id = $4
                                """;
                try {
                        String jsonValue = isoObjectMapper().writeValueAsString(value);
                        return pgPool.preparedQuery(sql)
                                        .execute(Tuple.of(key, jsonValue, runId.value(), tenantId.value()))
                                        .replaceWithVoid();
                } catch (Exception e) {
                        return Uni.createFrom().failure(e);
                }
        }

        @Override
        public Uni<Void> updateContextVariable(WorkflowRunId runId, String key, Object value) {
                // $2 is cast through text: a String bound straight to a jsonb parameter is stored as a
                // quoted JSON string scalar, which would nest the value as a string inside the document.
                String sql = """
                                UPDATE workflow_runs
                                SET context_variables = jsonb_set(
                                    COALESCE(context_variables, '{}'::jsonb),
                                    ARRAY[$1],
                                    $2::text::jsonb,
                                    true
                                ),
                                last_updated_at = NOW()
                                WHERE run_id = $3
                                """;

                try {
                        String jsonValue = isoObjectMapper().writeValueAsString(value);
                        return pgPool.preparedQuery(sql)
                                        .execute(Tuple.of(key, jsonValue, runId.value()))
                                        .replaceWithVoid();
                } catch (Exception e) {
                        return Uni.createFrom().failure(e);
                }
        }

        @Override
        public Uni<Void> updateNodeExecution(
                        WorkflowRunId runId,
                        TenantId tenantId,
                        tech.kayys.gamelan.engine.node.NodeId nodeId,
                        NodeExecutionSnapshot snapshot) {
                if (runId == null || tenantId == null || nodeId == null || snapshot == null) {
                        return Uni.createFrom().failure(new IllegalArgumentException("Run, tenant, node, and snapshot are required"));
                }
                String sql = """
                                UPDATE workflow_runs
                                SET node_executions = jsonb_set(
                                    COALESCE(node_executions, '{}'::jsonb),
                                    ARRAY[$1],
                                    $2::text::jsonb,
                                    true
                                ),
                                last_updated_at = NOW()
                                WHERE run_id = $3 AND tenant_id = $4
                                """;
                try {
                        String jsonValue = isoObjectMapper().writeValueAsString(snapshot);
                        return pgPool.preparedQuery(sql)
                                        .execute(Tuple.of(nodeId.value(), jsonValue, runId.value(), tenantId.value()))
                                        .replaceWithVoid();
                } catch (Exception e) {
                        return Uni.createFrom().failure(e);
                }
        }

        @Override
        public Uni<Void> updateNodeExecution(WorkflowRunId runId, tech.kayys.gamelan.engine.node.NodeId nodeId,
                        NodeExecutionSnapshot snapshot) {
                String sql = """
                                UPDATE workflow_runs
                                SET node_executions = jsonb_set(
                                    COALESCE(node_executions, '{}'::jsonb),
                                    ARRAY[$1],
                                    $2::text::jsonb,
                                    true
                                ),
                                last_updated_at = NOW()
                                WHERE run_id = $3
                                """;

                try {
                        String jsonValue = isoObjectMapper().writeValueAsString(snapshot);
                        return pgPool.preparedQuery(sql)
                                        .execute(Tuple.of(nodeId.value(), jsonValue, runId.value()))
                                        .replaceWithVoid();
                } catch (Exception e) {
                        return Uni.createFrom().failure(e);
                }
        }

        private Uni<WorkflowRun> toDomain(WorkflowRunEntity entity) {
                if (entity == null) {
                        return Uni.createFrom().nullItem();
                }

                TenantId tenantId = TenantId.of(entity.getTenantId());
                WorkflowDefinitionId definitionId = WorkflowDefinitionId.of(entity.getDefinitionId());
                return definitionRepository.findByIdIncludingInactive(definitionId, tenantId)
                                .flatMap(definition -> {
                                        if (definition == null) {
                                                return Uni.createFrom().failure(new NoSuchElementException(
                                                                "WorkflowDefinition not found: "
                                                                                + definitionId.value()));
                                        }
                                        return Uni.createFrom().item(toDomain(entity, definition));
                                });
        }

        private WorkflowRun toDomain(WorkflowRunEntity entity, WorkflowDefinition definition) {
                return WorkflowRunEntityMapper.toDomain(entity, definition);
        }

        private Uni<List<WorkflowRun>> toDomains(List<WorkflowRunEntity> entities) {
                if (entities == null || entities.isEmpty()) {
                        return Uni.createFrom().item(List.of());
                }
                return Multi.createFrom().iterable(entities)
                                .onItem().transformToUniAndConcatenate(this::toDomain)
                                .collect().asList();
        }
}
