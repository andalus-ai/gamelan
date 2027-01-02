package tech.kayys.gamelan.engine.grpc;

import io.quarkus.security.identity.CurrentIdentityAssociation;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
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
    CurrentIdentityAssociation currentIdentityAssociation;

    @AroundInvoke
    public Object requireExecutorRole(InvocationContext invocation) {
        Class<?> returnType = invocation.getMethod().getReturnType();
        if (Uni.class.isAssignableFrom(returnType)) {
            return currentIdentityAssociation.getDeferredIdentity().chain(identity -> {
                try {
                    requireExecutorRole(identity);
                    return (Uni<?>) invocation.proceed();
                } catch (Exception failure) {
                    return Uni.createFrom().failure(failure);
                }
            });
        }
        if (Multi.class.isAssignableFrom(returnType)) {
            return currentIdentityAssociation.getDeferredIdentity().onItem().transformToMulti(identity -> {
                try {
                    requireExecutorRole(identity);
                    return (Multi<?>) invocation.proceed();
                } catch (Exception failure) {
                    return Multi.createFrom().failure(failure);
                }
            });
        }
        throw new IllegalStateException(
                "@ExecutorRoleRequired supports only Uni- or Multi-returning gRPC methods: "
                        + invocation.getMethod());
    }

    private void requireExecutorRole(SecurityIdentity identity) {
        if (identity == null || identity.isAnonymous()) {
            throw new ForbiddenException("An authenticated executor identity is required");
        }
        if (!identity.hasRole("gamelan-executor")) {
            throw new ForbiddenException("The gamelan-executor role is required");
        }
    }
}
