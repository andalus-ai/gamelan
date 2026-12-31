package tech.kayys.gamelan.engine.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import io.grpc.Metadata;
import io.quarkus.security.AuthenticationFailedException;

class GrpcBearerTokenSecurityMechanismTest {

    private final GrpcBearerTokenSecurityMechanism mechanism = new GrpcBearerTokenSecurityMechanism();

    @Test
    void handlesAuthorizationMetadata() {
        Metadata metadata = new Metadata();
        metadata.put(GrpcBearerTokenSecurityMechanism.AUTHORIZATION_METADATA_KEY, "Bearer signed-token");

        assertTrue(mechanism.handles(metadata));
        GrpcBearerTokenAuthenticationRequest request = assertInstanceOf(
                GrpcBearerTokenAuthenticationRequest.class, mechanism.createAuthenticationRequest(metadata));
        assertEquals("signed-token", request.credential().getToken());
    }

    @Test
    void doesNotClaimCallsWithoutAuthorizationMetadata() {
        assertFalse(mechanism.handles(new Metadata()));
    }

    @Test
    void rejectsUnsupportedAuthorizationScheme() {
        Metadata metadata = new Metadata();
        metadata.put(GrpcBearerTokenSecurityMechanism.AUTHORIZATION_METADATA_KEY, "Basic abc");

        assertThrows(AuthenticationFailedException.class,
                () -> mechanism.createAuthenticationRequest(metadata));
    }

    @Test
    void rejectsEmptyOrWhitespaceContainingToken() {
        Metadata empty = new Metadata();
        empty.put(GrpcBearerTokenSecurityMechanism.AUTHORIZATION_METADATA_KEY, "Bearer ");

        Metadata malformed = new Metadata();
        malformed.put(GrpcBearerTokenSecurityMechanism.AUTHORIZATION_METADATA_KEY, "Bearer token with-spaces");

        assertThrows(AuthenticationFailedException.class, () -> mechanism.createAuthenticationRequest(empty));
        assertThrows(AuthenticationFailedException.class, () -> mechanism.createAuthenticationRequest(malformed));
    }
}
