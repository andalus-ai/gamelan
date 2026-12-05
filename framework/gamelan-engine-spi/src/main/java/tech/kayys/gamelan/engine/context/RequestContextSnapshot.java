package tech.kayys.gamelan.engine.context;

import java.util.Objects;
import java.util.Optional;

import tech.kayys.gamelan.engine.tenant.TenantId;

/**
 * Immutable, container-neutral identity captured at a request boundary.
 *
 * <p>This value can be passed explicitly to another thread, executor, or
 * process. It does not install itself into thread-local or CDI state; the
 * hosting runtime is responsible for applying and cleaning up context.</p>
 */
public record RequestContextSnapshot(
        String requestId,
        Optional<TenantId> tenantId,
        Optional<String> userId) {

    public RequestContextSnapshot {
        if (requestId == null || requestId.isBlank()) {
            throw new IllegalArgumentException("requestId cannot be null or blank");
        }
        requestId = requestId.trim();
        tenantId = tenantId == null ? Optional.empty() : tenantId;
        userId = userId == null ? Optional.empty() : userId;
    }

    public static RequestContextSnapshot capture(RequestContext context) {
        Objects.requireNonNull(context, "context");
        return new RequestContextSnapshot(
                context.getRequestId(),
                context.getTenantId(),
                context.getUserId());
    }
}
