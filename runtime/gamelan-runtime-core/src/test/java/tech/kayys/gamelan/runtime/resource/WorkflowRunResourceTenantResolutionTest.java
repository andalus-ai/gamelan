package tech.kayys.gamelan.runtime.resource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import jakarta.ws.rs.ForbiddenException;
import tech.kayys.gamelan.engine.context.RequestContext;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.security.GamelanConfig;

class WorkflowRunResourceTenantResolutionTest {

    @Test
    void multiTenantRestRequestFailsClosedWhenAuthenticatedTenantIsMissing() {
        WorkflowRunResource resource = resource(true, "system", new RequestContext());

        assertThrows(ForbiddenException.class, resource::tenant,
                "the REST resource must not fall back to the configured system tenant");
    }

    @Test
    void multiTenantRestRequestUsesAuthenticatedTenant() {
        RequestContext requestContext = new RequestContext();
        requestContext.setTenantId(TenantId.of("tenant-a"));
        WorkflowRunResource resource = resource(true, "system", requestContext);

        assertEquals(TenantId.of("tenant-a"), resource.tenant());
    }

    @Test
    void singleTenantRestRequestRetainsConfiguredDefault() {
        WorkflowRunResource resource = resource(false, "local-tenant", new RequestContext());

        assertEquals(TenantId.of("local-tenant"), resource.tenant());
    }

    private WorkflowRunResource resource(
            boolean multiTenancyEnabled,
            String defaultTenant,
            RequestContext requestContext) {
        WorkflowRunResource resource = new WorkflowRunResource();
        resource.requestContext = requestContext;
        resource.config = new GamelanConfig(multiTenancyEnabled, defaultTenant);
        return resource;
    }
}
