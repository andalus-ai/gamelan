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
}
