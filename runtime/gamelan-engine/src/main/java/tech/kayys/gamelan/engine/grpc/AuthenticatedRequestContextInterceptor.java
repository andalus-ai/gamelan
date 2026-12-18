package tech.kayys.gamelan.engine.grpc;

import org.eclipse.microprofile.jwt.JsonWebToken;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import jakarta.inject.Inject;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.Interceptor;
import jakarta.interceptor.InvocationContext;
import jakarta.annotation.Priority;
import tech.kayys.gamelan.engine.context.RequestContext;
import tech.kayys.gamelan.engine.tenant.TenantId;

/**
 * Bridges Quarkus-verified JWT identity into Gamelan's portable request context.
 *
 * <p>Only the authenticated principal is authoritative. Caller-supplied tenant
 * metadata and tenant fields in request messages never establish identity.</p>
 */
@AuthenticatedRequestContext
@Interceptor
@Priority(Interceptor.Priority.APPLICATION + 100)
public class AuthenticatedRequestContextInterceptor {

    @Inject
    SecurityIdentity securityIdentity;

    @Inject
    RequestContext requestContext;

    @AroundInvoke
    public Object populateIdentity(InvocationContext invocation) throws Exception {
        if (securityIdentity == null || securityIdentity.isAnonymous()) {
            throw new AuthenticationFailedException("An authenticated JWT principal is required");
        }

        if (!(securityIdentity.getPrincipal() instanceof JsonWebToken jwt)) {
            throw new AuthenticationFailedException("A verified JWT principal is required");
        }

        String actorId = jwt.getClaim("sub");
        if (actorId == null || actorId.isBlank()) {
            actorId = jwt.getName();
        }
        if (actorId == null || actorId.isBlank()) {
            throw new AuthenticationFailedException("The authenticated JWT has no subject");
        }

        requestContext.setUserId(actorId);

        Object tenantClaim = jwt.getClaim("tenant_id");
        if (tenantClaim != null && !tenantClaim.toString().isBlank()) {
            requestContext.setTenantId(TenantId.of(tenantClaim.toString()));
        } else {
            // Never retain tenant identity from an earlier/nested request scope.
            requestContext.clearTenantId();
        }

        return invocation.proceed();
    }
}
