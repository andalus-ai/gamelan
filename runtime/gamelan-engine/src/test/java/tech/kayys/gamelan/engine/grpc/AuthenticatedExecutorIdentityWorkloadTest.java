package tech.kayys.gamelan.engine.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.eclipse.microprofile.jwt.JsonWebToken;
import org.junit.jupiter.api.Test;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.ForbiddenException;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnership;
import tech.kayys.gamelan.engine.executor.ownership.ExecutorOwnershipRepository;
import tech.kayys.gamelan.engine.executor.ownership.OwnershipClaimResult;

class AuthenticatedExecutorIdentityWorkloadTest {

    @Test
    void capturesWorkloadIdentityOnlyFromVerifiedJwtClaims() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        AuthenticatedExecutorIdentity.Caller caller = resolver.capture();

        assertEquals(true, caller.workloadScoped());
        assertEquals("release-1", caller.workloadIdentity().releaseId());
        assertEquals("workload-1", caller.workloadIdentity().workloadId());
        assertEquals(true, caller.workloadIdentity().allowsExecutorType(" EMAIL "));
    }

    @Test
    void rejectsWorkloadTokenWithExecutorIdClaim() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        JsonWebToken jwt = (JsonWebToken) resolver.securityIdentity.getPrincipal();
        when(jwt.getClaim("executor_id")).thenReturn("executor-1");

        assertThrows(AuthenticationFailedException.class, resolver::capture);
    }

    @Test
    void registrationClaimsExecutorIdAtomically() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        ExecutorOwnershipRepository repository = mock(ExecutorOwnershipRepository.class);
        resolver.ownershipRepositories = resolvable(repository);

        var caller = resolver.capture();
        ExecutorOwnership ownership = ExecutorOwnership.active(
                "executor-1", "email", caller.workloadIdentity(), Instant.now());
        when(repository.claim(org.mockito.ArgumentMatchers.any()))
                .thenReturn(Uni.createFrom().item(OwnershipClaimResult.claimed(ownership)));

        assertEquals("executor-1", resolver.authorizeRegistration(caller, "executor-1", "email")
                .await().indefinitely());
    }

    @Test
    void rejectsRegistrationWhenExecutorTypeIsNotAllowed() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        var caller = resolver.capture();

        assertThrows(ForbiddenException.class,
                () -> resolver.authorizeRegistration(caller, "executor-1", "database").await().indefinitely());
    }

    @Test
    void authorizesOnlyActiveExecutorOwnedByCapturedWorkload() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        ExecutorOwnershipRepository repository = mock(ExecutorOwnershipRepository.class);
        resolver.ownershipRepositories = resolvable(repository);
        var caller = resolver.capture();
        ExecutorOwnership ownership = ExecutorOwnership.active(
                "executor-1", "email", caller.workloadIdentity(), Instant.now());
        when(repository.findByExecutorId("executor-1"))
                .thenReturn(Uni.createFrom().item(Optional.of(ownership)));

        assertEquals("executor-1", resolver.authorizeExecutor(caller, "executor-1")
                .await().indefinitely());

        when(repository.findByExecutorId("executor-2"))
                .thenReturn(Uni.createFrom().item(Optional.empty()));
        assertThrows(ForbiddenException.class,
                () -> resolver.authorizeExecutor(caller, "executor-2").await().indefinitely());
    }

    @Test
    void revokesOnlyTheCapturedWorkloadOwnership() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        ExecutorOwnershipRepository repository = mock(ExecutorOwnershipRepository.class);
        resolver.ownershipRepositories = resolvable(repository);
        var caller = resolver.capture();
        ExecutorOwnership ownership = ExecutorOwnership.active(
                "executor-1", "email", caller.workloadIdentity(), Instant.now());
        when(repository.findByExecutorId("executor-1"))
                .thenReturn(Uni.createFrom().item(Optional.of(ownership)));
        when(repository.revoke(org.mockito.ArgumentMatchers.eq("executor-1"),
                org.mockito.ArgumentMatchers.eq(caller.workloadIdentity()), org.mockito.ArgumentMatchers.any()))
                .thenReturn(Uni.createFrom().item(true));

        assertEquals("executor-1", resolver.revokeExecutor(caller, "executor-1").await().indefinitely());
        verify(repository).revoke(org.mockito.ArgumentMatchers.eq("executor-1"),
                org.mockito.ArgumentMatchers.eq(caller.workloadIdentity()),
                org.mockito.ArgumentMatchers.any());
    }

    @Test
    void repeatedUnregisterCanFinishCleanupAfterOwnershipWasRevoked() {
        AuthenticatedExecutorIdentity resolver = workloadResolver();
        ExecutorOwnershipRepository repository = mock(ExecutorOwnershipRepository.class);
        resolver.ownershipRepositories = resolvable(repository);
        var caller = resolver.capture();
        Instant now = Instant.now();
        ExecutorOwnership revoked = new ExecutorOwnership(
                "executor-1", caller.workloadIdentity().issuer(), caller.workloadIdentity().subject(),
                caller.workloadIdentity().tenantId(), caller.workloadIdentity().releaseId(),
                caller.workloadIdentity().workloadId(), "email", now, now,
                ExecutorOwnership.Status.REVOKED, 1);
        when(repository.findByExecutorId("executor-1"))
                .thenReturn(Uni.createFrom().item(Optional.of(revoked)));

        assertEquals("executor-1", resolver.revokeExecutor(caller, "executor-1").await().indefinitely());
        org.mockito.Mockito.verify(repository, org.mockito.Mockito.never())
                .revoke(org.mockito.ArgumentMatchers.anyString(),
                        org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any());
    }

    @SuppressWarnings("unchecked")
    private Instance<ExecutorOwnershipRepository> resolvable(ExecutorOwnershipRepository repository) {
        Instance<ExecutorOwnershipRepository> instance = mock(Instance.class);
        when(instance.isResolvable()).thenReturn(true);
        when(instance.get()).thenReturn(repository);
        return instance;
    }

    private AuthenticatedExecutorIdentity workloadResolver() {
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(jwt.getIssuer()).thenReturn("https://issuer.example");
        when(jwt.getSubject()).thenReturn("subject-1");
        when(jwt.getClaim("tenant_id")).thenReturn("tenant-1");
        when(jwt.getClaim("release_id")).thenReturn("release-1");
        when(jwt.getClaim("workload_id")).thenReturn("workload-1");
        when(jwt.getClaim("allowed_executor_types")).thenReturn(List.of("email"));
        when(jwt.getClaim("registration_allowed")).thenReturn(Boolean.TRUE);
        SecurityIdentity identity = mock(SecurityIdentity.class);
        when(identity.isAnonymous()).thenReturn(false);
        when(identity.getPrincipal()).thenReturn(jwt);

        AuthenticatedExecutorIdentity resolver = new AuthenticatedExecutorIdentity();
        resolver.securityIdentity = identity;
        resolver.ownershipMode = "workload";
        return resolver;
    }
}
