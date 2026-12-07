package tech.kayys.gamelan.engine.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.eclipse.microprofile.jwt.JsonWebToken;
import org.junit.jupiter.api.Test;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import jakarta.interceptor.InvocationContext;
import tech.kayys.gamelan.engine.context.RequestContext;

class AuthenticatedRequestContextInterceptorTest {

    @Test
    void copiesVerifiedSubjectAndTenantClaimIntoRequestContext() throws Exception {
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(jwt.getClaim("sub")).thenReturn("actor-17");
        when(jwt.getName()).thenReturn("actor-17");
        when(jwt.getClaim("tenant_id")).thenReturn("tenant-42");

        SecurityIdentity identity = mock(SecurityIdentity.class);
        when(identity.isAnonymous()).thenReturn(false);
        when(identity.getPrincipal()).thenReturn(jwt);

        RequestContext requestContext = new RequestContext();
        AuthenticatedRequestContextInterceptor interceptor = new AuthenticatedRequestContextInterceptor();
        interceptor.securityIdentity = identity;
        interceptor.requestContext = requestContext;

        InvocationContext invocation = mock(InvocationContext.class);
        when(invocation.proceed()).thenReturn("invoked");

        assertEquals("invoked", interceptor.populateIdentity(invocation));
        assertEquals("actor-17", requestContext.getUserId().orElseThrow());
        assertEquals("tenant-42", requestContext.getTenantId().orElseThrow().value());
    }

    @Test
    void leavesTenantUnsetWhenVerifiedJwtHasNoTenantClaim() throws Exception {
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(jwt.getClaim("sub")).thenReturn("actor-17");
        when(jwt.getName()).thenReturn("actor-17");
        when(jwt.getClaim("tenant_id")).thenReturn(null);

        SecurityIdentity identity = mock(SecurityIdentity.class);
        when(identity.isAnonymous()).thenReturn(false);
        when(identity.getPrincipal()).thenReturn(jwt);

        RequestContext requestContext = new RequestContext();
        AuthenticatedRequestContextInterceptor interceptor = new AuthenticatedRequestContextInterceptor();
        interceptor.securityIdentity = identity;
        interceptor.requestContext = requestContext;

        InvocationContext invocation = mock(InvocationContext.class);
        when(invocation.proceed()).thenReturn("invoked");

        interceptor.populateIdentity(invocation);

        assertEquals("actor-17", requestContext.getUserId().orElseThrow());
        assertFalse(requestContext.hasTenant());
    }

    @Test
    void clearsExistingTenantWhenVerifiedJwtHasNoTenantClaim() throws Exception {
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(jwt.getClaim("sub")).thenReturn("actor-17");
        when(jwt.getName()).thenReturn("actor-17");
        when(jwt.getClaim("tenant_id")).thenReturn(null);

        SecurityIdentity identity = mock(SecurityIdentity.class);
        when(identity.isAnonymous()).thenReturn(false);
        when(identity.getPrincipal()).thenReturn(jwt);

        RequestContext requestContext = new RequestContext();
        requestContext.setTenantId(tech.kayys.gamelan.engine.tenant.TenantId.of("stale-tenant"));
        AuthenticatedRequestContextInterceptor interceptor = new AuthenticatedRequestContextInterceptor();
        interceptor.securityIdentity = identity;
        interceptor.requestContext = requestContext;

        InvocationContext invocation = mock(InvocationContext.class);
        when(invocation.proceed()).thenReturn("invoked");

        interceptor.populateIdentity(invocation);

        assertEquals("actor-17", requestContext.getUserId().orElseThrow());
        assertFalse(requestContext.hasTenant());
    }

    @Test
    void rejectsAnonymousAndNonJwtPrincipals() throws Exception {
        SecurityIdentity anonymous = mock(SecurityIdentity.class);
        when(anonymous.isAnonymous()).thenReturn(true);

        AuthenticatedRequestContextInterceptor interceptor = new AuthenticatedRequestContextInterceptor();
        interceptor.securityIdentity = anonymous;
        interceptor.requestContext = new RequestContext();

        assertThrows(AuthenticationFailedException.class,
                () -> interceptor.populateIdentity(mock(InvocationContext.class)));

        SecurityIdentity nonJwt = mock(SecurityIdentity.class);
        when(nonJwt.isAnonymous()).thenReturn(false);
        when(nonJwt.getPrincipal()).thenReturn(() -> "service-principal");
        interceptor.securityIdentity = nonJwt;

        assertThrows(AuthenticationFailedException.class,
                () -> interceptor.populateIdentity(mock(InvocationContext.class)));
    }
}
