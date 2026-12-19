package tech.kayys.gamelan.engine.grpc;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.jwt.JsonWebToken;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.ServiceUnavailableException;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnership;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnershipRepository;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorWorkloadIdentity;
import tech.kayys.gamelan.engine.executor.ownership.OwnershipClaimResult;

/** Resolves verified executor callers and enforces durable ownership in opt-in workload mode. */
@ApplicationScoped
public class AuthenticatedExecutorIdentity {

    @Inject SecurityIdentity securityIdentity;
    @Inject Instance<ExecutorOwnershipRepository> ownershipRepositories;
    @ConfigProperty(name = "gamelan.executor-ownership.mode", defaultValue = "strict")
    String ownershipMode;

    public Caller capture() {
        JsonWebToken jwt = requireVerifiedJwt();
        if (!"workload".equalsIgnoreCase(ownershipMode)) {
            return Caller.executorScoped(requireExecutorId(jwt));
        }
        if (jwt.getClaim("executor_id") != null) {
            throw new AuthenticationFailedException("Workload-scoped executor tokens must not contain executor_id");
        }
        return Caller.workloadScoped(resolveWorkloadIdentity(jwt));
    }

    public String requireExecutorId() { return requireExecutorId(requireVerifiedJwt()); }

    public String requireOwns(String requestedExecutorId) {
        return requireOwns(requireExecutorId(), requestedExecutorId);
    }

    public Uni<String> authorizeRegistration(Caller caller, String executorId, String executorType) {
        if (caller == null) return Uni.createFrom().failure(new AuthenticationFailedException("Executor caller is required"));
        if (!caller.workloadScoped()) {
            try { return Uni.createFrom().item(requireOwns(caller.executorId(), executorId)); }
            catch (RuntimeException failure) { return Uni.createFrom().failure(failure); }
        }
        ExecutorWorkloadIdentity owner = caller.workloadIdentity();
        if (!owner.registrationAllowed() || !owner.allowsExecutorType(executorType)) {
            return Uni.createFrom().failure(new ForbiddenException("Executor registration is not permitted"));
        }
        if (executorId == null || executorId.isBlank()) {
            return Uni.createFrom().failure(new ForbiddenException("An executor ID is required"));
        }
        ExecutorOwnership requested = ExecutorOwnership.active(executorId, executorType, owner, Instant.now());
        return repository().chain(repo -> repo.claim(requested)).onItem().transform(result -> {
            if (result.status() == OwnershipClaimResult.Status.CLAIMED
                    || result.status() == OwnershipClaimResult.Status.ALREADY_OWNED) return executorId.trim();
            throw new ForbiddenException("The executor ID is unavailable");
        });
    }

    public Uni<String> authorizeExecutor(Caller caller, String requestedExecutorId) {
        if (caller == null) return Uni.createFrom().failure(new AuthenticationFailedException("Executor caller is required"));
        if (!caller.workloadScoped()) {
            try { return Uni.createFrom().item(requireOwns(caller.executorId(), requestedExecutorId)); }
            catch (RuntimeException failure) { return Uni.createFrom().failure(failure); }
        }
        if (requestedExecutorId == null || requestedExecutorId.isBlank()) {
            return Uni.createFrom().failure(new ForbiddenException("An executor ID is required"));
        }
        ExecutorWorkloadIdentity owner = caller.workloadIdentity();
        return repository().chain(repo -> repo.findByExecutorId(requestedExecutorId.trim())).onItem().transform(found -> {
            ExecutorOwnership binding = found.orElseThrow(
                    () -> new ForbiddenException("The executor is not owned by this workload"));
            if (binding.status() != ExecutorOwnership.Status.ACTIVE || !binding.isOwnedBy(owner)
                    || !owner.allowsExecutorType(binding.executorType())) {
                throw new ForbiddenException("The executor is not owned by this workload");
            }
            return binding.executorId();
        });
    }

    /**
     * Revokes a workload-owned executor binding before unregistering the runtime
     * registration. Strict executor-scoped credentials retain their legacy behavior.
     */
    public Uni<String> revokeExecutor(Caller caller, String requestedExecutorId) {
        if (caller == null) {
            return Uni.createFrom().failure(new AuthenticationFailedException("Executor caller is required"));
        }
        if (!caller.workloadScoped()) {
            try {
                return Uni.createFrom().item(requireOwns(caller.executorId(), requestedExecutorId));
            } catch (RuntimeException failure) {
                return Uni.createFrom().failure(failure);
            }
        }
        return authorizeExecutor(caller, requestedExecutorId)
                .chain(executorId -> repository().chain(repo ->
                        repo.revoke(executorId, caller.workloadIdentity(), Instant.now())
                                .onItem().transform(revoked -> {
                                    if (!revoked) {
                                        throw new ForbiddenException("The executor ownership could not be revoked");
                                    }
                                    return executorId;
                                })));
    }

    /** Legacy strict tokens can omit this new field because their JWT identifies one executor. */
    public Uni<String> authorizeExecutorMessage(Caller caller, String messageExecutorId) {
        if (caller != null && !caller.workloadScoped()
                && (messageExecutorId == null || messageExecutorId.isBlank())) {
            return Uni.createFrom().item(caller.executorId());
        }
        return authorizeExecutor(caller, messageExecutorId);
    }

    private Uni<ExecutorOwnershipRepository> repository() {
        if (ownershipRepositories == null || !ownershipRepositories.isResolvable()) {
            return Uni.createFrom().failure(new ServiceUnavailableException("Executor ownership storage is not configured"));
        }
        return Uni.createFrom().item(ownershipRepositories.get());
    }

    private JsonWebToken requireVerifiedJwt() {
        if (securityIdentity == null || securityIdentity.isAnonymous()) {
            throw new AuthenticationFailedException("An authenticated executor JWT is required");
        }
        if (!(securityIdentity.getPrincipal() instanceof JsonWebToken jwt)) {
            throw new AuthenticationFailedException("A verified executor JWT is required");
        }
        return jwt;
    }

    private String requireExecutorId(JsonWebToken jwt) {
        Object claim = jwt.getClaim("executor_id");
        String id = claim == null ? null : claim.toString().trim();
        if (id == null || id.isBlank()) throw new AuthenticationFailedException("The executor JWT must contain an executor_id claim");
        return id;
    }

    private ExecutorWorkloadIdentity resolveWorkloadIdentity(JsonWebToken jwt) {
        Object allowedClaim = jwt.getClaim("allowed_executor_types");
        if (!(allowedClaim instanceof Collection<?> values)) {
            throw new AuthenticationFailedException("The workload JWT must contain allowed_executor_types");
        }
        Set<String> allowedTypes = new LinkedHashSet<>();
        for (Object value : values) {
            if (!(value instanceof String type) || type.isBlank()) {
                throw new AuthenticationFailedException("Invalid allowed_executor_types claim");
            }
            allowedTypes.add(type);
        }
        Object registrationClaim = jwt.getClaim("registration_allowed");
        if (!(registrationClaim instanceof Boolean registrationAllowed)) {
            throw new AuthenticationFailedException("The workload JWT must contain registration_allowed");
        }
        try {
            return new ExecutorWorkloadIdentity(jwt.getIssuer(), jwt.getSubject(),
                    requiredClaim(jwt, "tenant_id"), requiredClaim(jwt, "release_id"),
                    requiredClaim(jwt, "workload_id"), allowedTypes, registrationAllowed);
        } catch (IllegalArgumentException failure) {
            throw new AuthenticationFailedException("The workload JWT has incomplete identity claims", failure);
        }
    }

    private String requiredClaim(JsonWebToken jwt, String name) {
        Object value = jwt.getClaim(name);
        if (value == null || value.toString().isBlank()) throw new AuthenticationFailedException("The workload JWT must contain " + name);
        return value.toString();
    }

    private String requireOwns(String authenticatedId, String requestedId) {
        if (requestedId == null || requestedId.isBlank() || !authenticatedId.equals(requestedId)) {
            throw new ForbiddenException("The authenticated executor cannot access the requested executor");
        }
        return authenticatedId;
    }

    public record Caller(boolean workloadScoped, String executorId, ExecutorWorkloadIdentity workloadIdentity) {
        static Caller executorScoped(String id) { return new Caller(false, id, null); }
        static Caller workloadScoped(ExecutorWorkloadIdentity identity) { return new Caller(true, null, identity); }
    }
}
