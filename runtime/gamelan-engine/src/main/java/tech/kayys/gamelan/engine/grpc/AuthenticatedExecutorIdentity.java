package tech.kayys.gamelan.engine.grpc;

import org.eclipse.microprofile.jwt.JsonWebToken;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.ForbiddenException;

/**
 * Resolves the executor workload identity from a verified JWT.
 *
 * <p>The executor_id claim is provisioned per workload and is never accepted
 * from an RPC request as proof of identity.</p>
 */
@ApplicationScoped
public class AuthenticatedExecutorIdentity {

    @Inject
    SecurityIdentity securityIdentity;

    public String requireExecutorId() {
        if (securityIdentity == null || securityIdentity.isAnonymous()) {
            throw new AuthenticationFailedException("An authenticated executor JWT is required");
        }
        if (!(securityIdentity.getPrincipal() instanceof JsonWebToken jwt)) {
            throw new AuthenticationFailedException("A verified executor JWT is required");
        }
        Object claim = jwt.getClaim("executor_id");
        String executorId = claim != null ? claim.toString().trim() : null;
        if (executorId == null || executorId.isBlank()) {
            throw new AuthenticationFailedException("The executor JWT must contain an executor_id claim");
        }
        return executorId;
    }

    public String requireOwns(String requestedExecutorId) {
        String authenticatedExecutorId = requireExecutorId();
        if (requestedExecutorId == null || requestedExecutorId.isBlank()
                || !authenticatedExecutorId.equals(requestedExecutorId)) {
            throw new ForbiddenException("The authenticated executor cannot access the requested executor");
        }
        return authenticatedExecutorId;
    }
}
