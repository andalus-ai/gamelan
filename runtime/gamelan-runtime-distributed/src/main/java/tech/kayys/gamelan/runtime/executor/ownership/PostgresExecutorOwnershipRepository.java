package tech.kayys.gamelan.runtime.executor.ownership;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;

import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.sqlclient.Pool;
import io.vertx.mutiny.sqlclient.Row;
import io.vertx.mutiny.sqlclient.RowSet;
import io.vertx.mutiny.sqlclient.SqlConnection;
import io.vertx.mutiny.sqlclient.Tuple;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnership;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnershipRepository;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorWorkloadIdentity;
import tech.kayys.gamelan.engine.executor.ownership.OwnershipClaimResult;

/**
 * PostgreSQL authority for executor-ID ownership in distributed deployments.
 *
 * <p>Claims are insert-first and rely on the database primary key, not a
 * process-local lock. The conflicting row is read only after the insert has
 * completed, in the same transaction. Ownership is never updated by claim.</p>
 */
@ApplicationScoped
@IfBuildProperty(name = "gamelan.executor-ownership.store", stringValue = "postgres")
public class PostgresExecutorOwnershipRepository implements ExecutorOwnershipRepository {

    private static final String SELECT_BY_ID = """
            SELECT executor_id, issuer, subject, tenant_id, release_id, workload_id,
                   executor_type, created_at, updated_at, status, version
              FROM executor_ownerships
             WHERE executor_id = $1
            """;

    @Inject
    Pool pgPool;

    @Override
    public Uni<OwnershipClaimResult> claim(ExecutorOwnership requested) {
        if (requested == null) {
            return Uni.createFrom().failure(new IllegalArgumentException("ownership is required"));
        }
        if (requested.status() != ExecutorOwnership.Status.ACTIVE || requested.version() != 0) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                    "new ownership claims must start ACTIVE at version 0"));
        }

        return pgPool.withTransaction(connection ->
                connection.preparedQuery("""
                        INSERT INTO executor_ownerships (
                            executor_id, issuer, subject, tenant_id, release_id, workload_id,
                            executor_type, created_at, updated_at, status, version
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'ACTIVE',0)
                        ON CONFLICT (executor_id) DO NOTHING
                        RETURNING executor_id
                        """)
                        .execute(toTuple(requested))
                        .onItem().transformToUni(inserted -> {
                            if (inserted.size() == 1) {
                                return appendEvent(connection, requested.executorId(), "CLAIMED",
                                        requested.issuer(), requested.subject(), requested.tenantId(),
                                        requested.releaseId(), requested.workloadId(), requested.executorType())
                                        .replaceWith(OwnershipClaimResult.claimed(requested));
                            }
                            return connection.preparedQuery(SELECT_BY_ID)
                                    .execute(Tuple.of(requested.executorId()))
                                    .onItem().transform(rows -> classifyConflict(rows, requested));
                        }));
    }

    @Override
    public Uni<Optional<ExecutorOwnership>> findByExecutorId(String executorId) {
        if (executorId == null || executorId.isBlank()) {
            return Uni.createFrom().item(Optional.empty());
        }
        return pgPool.preparedQuery(SELECT_BY_ID)
                .execute(Tuple.of(executorId.trim()))
                .onItem().transform(rows -> rows.size() == 0
                        ? Optional.empty()
                        : Optional.of(map(rows.iterator().next())));
    }

    @Override
    public Uni<Boolean> revoke(String executorId, ExecutorWorkloadIdentity owner, Instant revokedAt) {
        if (executorId == null || executorId.isBlank() || owner == null || revokedAt == null) {
            return Uni.createFrom().failure(new IllegalArgumentException(
                    "executorId, owner and revokedAt are required"));
        }

        return pgPool.withTransaction(connection ->
                connection.preparedQuery("""
                        UPDATE executor_ownerships
                           SET status = 'REVOKED', updated_at = $1, version = version + 1
                         WHERE executor_id = $2
                           AND issuer = $3 AND subject = $4 AND tenant_id = $5
                           AND release_id = $6 AND workload_id = $7
                           AND status = 'ACTIVE'
                        RETURNING executor_id, executor_type
                        """)
                        .execute(Tuple.tuple()
                                .addValue(toOffsetDateTime(revokedAt))
                                .addValue(executorId.trim())
                                .addValue(owner.issuer())
                                .addValue(owner.subject())
                                .addValue(owner.tenantId())
                                .addValue(owner.releaseId())
                                .addValue(owner.workloadId()))
                        .onItem().transformToUni(updated -> {
                            if (updated.size() == 0) {
                                return Uni.createFrom().item(false);
                            }
                            Row row = updated.iterator().next();
                            return appendEvent(connection, executorId.trim(), "REVOKED",
                                    owner.issuer(), owner.subject(), owner.tenantId(),
                                    owner.releaseId(), owner.workloadId(), row.getString("executor_type"))
                                    .replaceWith(true);
                        }));
    }

    private Uni<Void> appendEvent(SqlConnection connection, String executorId, String eventType,
            String issuer, String subject, String tenantId, String releaseId, String workloadId,
            String executorType) {
        return connection.preparedQuery("""
                INSERT INTO executor_ownership_events (
                    executor_id, event_type, issuer, subject, tenant_id, release_id,
                    workload_id, executor_type, occurred_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW())
                """)
                .execute(Tuple.tuple()
                        .addValue(executorId)
                        .addValue(eventType)
                        .addValue(issuer)
                        .addValue(subject)
                        .addValue(tenantId)
                        .addValue(releaseId)
                        .addValue(workloadId)
                        .addValue(executorType))
                .replaceWithVoid();
    }

    private static Tuple toTuple(ExecutorOwnership ownership) {
        return Tuple.tuple()
                .addValue(ownership.executorId())
                .addValue(ownership.issuer())
                .addValue(ownership.subject())
                .addValue(ownership.tenantId())
                .addValue(ownership.releaseId())
                .addValue(ownership.workloadId())
                .addValue(ownership.executorType())
                .addValue(toOffsetDateTime(ownership.createdAt()))
                .addValue(toOffsetDateTime(ownership.updatedAt()));
    }

    private static OwnershipClaimResult classifyConflict(RowSet<Row> rows, ExecutorOwnership requested) {
        if (rows.size() == 0) {
            // A row disappearing here would violate the no-delete ownership contract.
            throw new IllegalStateException("executor ownership conflict row disappeared");
        }
        ExecutorOwnership existing = map(rows.iterator().next());
        if (existing.status() == ExecutorOwnership.Status.ACTIVE
                && existing.executorType().equals(requested.executorType())
                && existing.isOwnedBy(identityOf(requested))) {
            return OwnershipClaimResult.alreadyOwned(existing);
        }
        // Do not return the existing record: callers must not learn another workload's identity.
        return OwnershipClaimResult.ownedByAnother();
    }

    private static ExecutorWorkloadIdentity identityOf(ExecutorOwnership ownership) {
        return new ExecutorWorkloadIdentity(ownership.issuer(), ownership.subject(),
                ownership.tenantId(), ownership.releaseId(), ownership.workloadId(),
                java.util.Set.of(ownership.executorType()), true);
    }

    private static ExecutorOwnership map(Row row) {
        return new ExecutorOwnership(
                row.getString("executor_id"),
                row.getString("issuer"),
                row.getString("subject"),
                row.getString("tenant_id"),
                row.getString("release_id"),
                row.getString("workload_id"),
                row.getString("executor_type"),
                row.getOffsetDateTime("created_at").toInstant(),
                row.getOffsetDateTime("updated_at").toInstant(),
                ExecutorOwnership.Status.valueOf(row.getString("status")),
                row.getLong("version"));
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
