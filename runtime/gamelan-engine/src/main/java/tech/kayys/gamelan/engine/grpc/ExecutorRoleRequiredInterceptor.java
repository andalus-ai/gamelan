package tech.kayys.gamelan.engine.grpc;

import io.quarkus.security.identity.SecurityIdentity;
import jakarta.annotation.Priority;
import jakarta.inject.Inject;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.Interceptor;
import jakarta.interceptor.InvocationContext;
import jakarta.ws.rs.ForbiddenException;

/** Enforces the executor workload role independently of JWT authentication. */
@ExecutorRoleRequired
@Interceptor
@Priority(Interceptor.Priority.APPLICATION + 110)
public class ExecutorRoleRequiredInterceptor {

    @Inject
    SecurityIdentity securityIdentity;

    @AroundInvoke
    public Object requireExecutorRole(InvocationContext invocation) throws Exception {
        if (securityIdentity == null || securityIdentity.isAnonymous()) {
            throw new ForbiddenException("An authenticated executor identity is required");
        }
        if (!securityIdentity.hasRole("gamelan-executor")) {
            throw new ForbiddenException("The gamelan-executor role is required");
        }
        return invocation.proceed();
    }
}
