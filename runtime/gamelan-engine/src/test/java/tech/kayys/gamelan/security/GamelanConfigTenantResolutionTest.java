package tech.kayys.gamelan.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.context.RequestContext;
import tech.kayys.gamelan.engine.tenant.TenantId;

class GamelanConfigTenantResolutionTest {

    @Test
    void multiTenantModeRequiresTrustedTenantContext() {
        GamelanConfig config = new GamelanConfig(true, "system");

        assertThrows(SecurityException.class,
                () -> config.resolveTenant(new RequestContext(), "attacker-tenant"));
    }

    @Test
    void requestTenantCannotOverrideAuthenticatedTenant() {
        GamelanConfig config = new GamelanConfig(true, "system");
        RequestContext context = new RequestContext();
        context.setTenantId(TenantId.of("trusted-tenant"));

        assertThrows(SecurityException.class,
                () -> config.resolveTenant(context, "attacker-tenant"));
    }

    @Test
    void authenticatedTenantIsAuthoritative() {
        GamelanConfig config = new GamelanConfig(true, "system");
        RequestContext context = new RequestContext();
        context.setTenantId(TenantId.of("trusted-tenant"));

        assertEquals(TenantId.of("trusted-tenant"),
                config.resolveTenant(context, "trusted-tenant"));
    }

    @Test
    void singleTenantModeUsesConfiguredDefault() {
        GamelanConfig config = new GamelanConfig(false, "local-tenant");

        assertEquals(TenantId.of("local-tenant"),
                config.resolveTenant(new RequestContext(), "caller-selected-tenant"));
    }
}
