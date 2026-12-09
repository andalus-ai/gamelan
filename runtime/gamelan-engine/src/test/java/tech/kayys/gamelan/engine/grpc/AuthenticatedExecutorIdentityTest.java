package tech.kayys.gamelan.engine.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.eclipse.microprofile.jwt.JsonWebToken;
import org.junit.jupiter.api.Test;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.SecurityIdentity;
import jakarta.ws.rs.ForbiddenException;

class AuthenticatedExecutorIdentityTest {

    @Test
    void resolvesExecutorIdOnlyFromVerifiedJwtClaim() {
        AuthenticatedExecutorIdentity resolver = resolver("executor-a");

        assertEquals("executor-a", resolver.requireExecutorId());
        assertEquals("executor-a", resolver.requireOwns("executor-a"));
    }

    @Test
    void rejectsMissingExecutorIdClaim() {
        AuthenticatedExecutorIdentity resolver = resolver(null);

        assertThrows(AuthenticationFailedException.class, resolver::requireExecutorId);
    }

    @Test
    void rejectsBlankExecutorIdClaim() {
        AuthenticatedExecutorIdentity resolver = resolver("  ");

        assertThrows(AuthenticationFailedException.class, resolver::requireExecutorId);
    }

    @Test
    void rejectsRequestForAnotherExecutor() {
        AuthenticatedExecutorIdentity resolver = resolver("executor-a");

        assertThrows(ForbiddenException.class, () -> resolver.requireOwns("executor-b"));
    }

    private AuthenticatedExecutorIdentity resolver(String executorId) {
        SecurityIdentity identity = mock(SecurityIdentity.class);
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(identity.isAnonymous()).thenReturn(false);
        when(identity.getPrincipal()).thenReturn(jwt);
        when(jwt.getClaim("executor_id")).thenReturn(executorId);

        AuthenticatedExecutorIdentity resolver = new AuthenticatedExecutorIdentity();
        resolver.securityIdentity = identity;
        return resolver;
    }
}
