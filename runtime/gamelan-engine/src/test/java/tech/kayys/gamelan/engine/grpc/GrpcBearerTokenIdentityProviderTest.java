package tech.kayys.gamelan.engine.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Set;
import java.util.function.Supplier;

import org.eclipse.microprofile.jwt.JsonWebToken;
import org.junit.jupiter.api.Test;

import io.quarkus.security.identity.AuthenticationRequestContext;
import io.quarkus.security.identity.SecurityIdentity;
import io.smallrye.jwt.auth.principal.JWTParser;
import io.smallrye.mutiny.Uni;

class GrpcBearerTokenIdentityProviderTest {

    @Test
    void supportsQuarkusAuthenticationRequestAttributes() {
        GrpcBearerTokenAuthenticationRequest request =
                new GrpcBearerTokenAuthenticationRequest(
                        new io.quarkus.security.credential.TokenCredential("signed-token", "Bearer"));

        request.setAttribute("trace-id", "trace-123");

        assertEquals("trace-123", request.getAttributes().get("trace-id"));
        assertThrows(UnsupportedOperationException.class,
                () -> request.getAttributes().put("other", "value"));

        request.setAttribute("trace-id", null);
        assertTrue(request.getAttributes().isEmpty());
    }

    @Test
    void verifiesTokenAndMapsVerifiedGroupsToRoles() throws Exception {
        JWTParser parser = mock(JWTParser.class);
        JsonWebToken jwt = mock(JsonWebToken.class);
        when(jwt.getGroups()).thenReturn(Set.of("gamelan-executor"));
        when(parser.parse("signed-token")).thenReturn(jwt);

        AuthenticationRequestContext context = mock(AuthenticationRequestContext.class);
        when(context.runBlocking(any())).thenAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            Supplier<SecurityIdentity> work = invocation.getArgument(0);
            return Uni.createFrom().item(work.get());
        });

        GrpcBearerTokenIdentityProvider provider = new GrpcBearerTokenIdentityProvider();
        provider.jwtParser = parser;

        GrpcBearerTokenAuthenticationRequest request =
                new GrpcBearerTokenAuthenticationRequest(
                        new io.quarkus.security.credential.TokenCredential("signed-token", "Bearer"));

        SecurityIdentity identity = provider.authenticate(request, context).await().indefinitely();

        assertInstanceOf(JsonWebToken.class, identity.getPrincipal());
        assertEquals(jwt, identity.getPrincipal());
        assertTrue(identity.hasRole("gamelan-executor"));
        assertEquals("signed-token",
                identity.getCredential(io.quarkus.security.credential.TokenCredential.class).getToken());
    }

    @Test
    void rejectsMalformedJwtThroughTheConfiguredParser() throws Exception {
        JWTParser parser = mock(JWTParser.class);
        when(parser.parse("malformed-token"))
                .thenThrow(new io.smallrye.jwt.auth.principal.ParseException("invalid token"));

        AuthenticationRequestContext context = mock(AuthenticationRequestContext.class);
        when(context.runBlocking(any())).thenAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            Supplier<SecurityIdentity> work = invocation.getArgument(0);
            return Uni.createFrom().item(work.get());
        });

        GrpcBearerTokenIdentityProvider provider = new GrpcBearerTokenIdentityProvider();
        provider.jwtParser = parser;

        GrpcBearerTokenAuthenticationRequest request =
                new GrpcBearerTokenAuthenticationRequest(
                        new io.quarkus.security.credential.TokenCredential("malformed-token", "Bearer"));

        assertThrows(io.quarkus.security.AuthenticationFailedException.class,
                () -> provider.authenticate(request, context).await().indefinitely());
    }
}
