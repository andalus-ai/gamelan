package tech.kayys.gamelan.engine.context;

import java.util.Optional;
import java.util.UUID;

import tech.kayys.gamelan.engine.tenant.TenantId;

/**
 * Mutable request-local holder. It is deliberately independent of CDI,
 * Mutiny, thread locals, and any particular runtime.
 *
 * <p>Use {@link #snapshot()} before crossing an asynchronous or executor
 * boundary; do not share this mutable instance between concurrent tasks.</p>
 */
public class RequestContext {

    private String requestId = UUID.randomUUID().toString();
    private TenantId tenantId;
    private String userId;

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public Optional<TenantId> getTenantId() {
        return Optional.ofNullable(tenantId);
    }

    public void setTenantId(TenantId tenantId) {
        this.tenantId = tenantId;
    }

    public void clearTenantId() {
        this.tenantId = null;
    }

    public boolean hasTenant() {
        return tenantId != null;
    }

    public Optional<String> getUserId() {
        return Optional.ofNullable(userId);
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    /** Capture the current identity as an immutable value for async hand-off. */
    public RequestContextSnapshot snapshot() {
        return RequestContextSnapshot.capture(this);
    }

    /** Replace this holder's values with a previously captured snapshot. */
    public void restore(RequestContextSnapshot snapshot) {
        java.util.Objects.requireNonNull(snapshot, "snapshot");
        this.requestId = snapshot.requestId();
        this.tenantId = snapshot.tenantId().orElse(null);
        this.userId = snapshot.userId().orElse(null);
    }
}
