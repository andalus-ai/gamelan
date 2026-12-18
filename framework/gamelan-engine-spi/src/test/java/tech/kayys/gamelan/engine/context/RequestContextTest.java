package tech.kayys.gamelan.engine.context;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.tenant.TenantId;

class RequestContextTest {

    @Test
    void createsRequestIdWithoutContainer() {
        RequestContext context = new RequestContext();

        assertNotNull(context.getRequestId());
        assertFalse(context.getRequestId().isBlank());
        assertTrue(context.getTenantId().isEmpty());
        assertTrue(context.getUserId().isEmpty());
    }

    @Test
    void storesAndClearsRequestIdentity() {
        RequestContext context = new RequestContext();
        TenantId tenantId = TenantId.of("tenant-a");

        context.setRequestId("request-123");
        context.setTenantId(tenantId);
        context.setUserId("user-456");

        assertEquals("request-123", context.getRequestId());
        assertEquals(tenantId, context.getTenantId().orElseThrow());
        assertEquals("user-456", context.getUserId().orElseThrow());
        assertTrue(context.hasTenant());

        context.clearTenantId();

        assertTrue(context.getTenantId().isEmpty());
        assertFalse(context.hasTenant());
        assertEquals("user-456", context.getUserId().orElseThrow());
    }

    @Test
    void snapshotIsImmutableAndCanRestoreAllIdentityFields() {
        RequestContext source = new RequestContext();
        source.setRequestId("request-123");
        source.setTenantId(TenantId.of("tenant-a"));
        source.setUserId("user-456");

        RequestContextSnapshot snapshot = source.snapshot();
        source.setRequestId("request-mutated");
        source.clearTenantId();
        source.setUserId(null);

        RequestContext target = new RequestContext();
        target.restore(snapshot);

        assertEquals("request-123", target.getRequestId());
        assertEquals(TenantId.of("tenant-a"), target.getTenantId().orElseThrow());
        assertEquals("user-456", target.getUserId().orElseThrow());
    }

    @Test
    void restoringSnapshotClearsIdentityThatWasAbsent() {
        RequestContext target = new RequestContext();
        target.setTenantId(TenantId.of("tenant-old"));
        target.setUserId("user-old");

        target.restore(new RequestContextSnapshot("request-new", null, null));

        assertEquals("request-new", target.getRequestId());
        assertTrue(target.getTenantId().isEmpty());
        assertTrue(target.getUserId().isEmpty());
    }

    @Test
    void rejectsSnapshotWithoutRequestId() {
        assertThrows(IllegalArgumentException.class,
                () -> new RequestContextSnapshot(" ", null, null));
    }
}
