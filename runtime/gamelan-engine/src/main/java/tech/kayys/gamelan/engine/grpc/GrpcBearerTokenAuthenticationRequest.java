package tech.kayys.gamelan.engine.grpc;

import java.util.Map;

import io.quarkus.security.credential.TokenCredential;
import io.quarkus.security.identity.request.AuthenticationRequest;

/**
 * Authentication request for JWTs received through gRPC metadata.
 *
 * <p>This is deliberately distinct from HTTP token authentication requests:
 * gRPC uses its own identity provider and SmallRye JWT parser because the
 * separate gRPC server does not run the HTTP authentication mechanism.</p>
 */
public record GrpcBearerTokenAuthenticationRequest(TokenCredential credential)
        implements AuthenticationRequest {

    @Override
    public Map<String, Object> getAttributes() {
        return Map.of();
    }
}
