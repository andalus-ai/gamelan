package tech.kayys.gamelan.engine.grpc;

import io.grpc.Metadata;
import io.quarkus.grpc.auth.GrpcSecurityMechanism;
import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.credential.TokenCredential;
import io.quarkus.security.identity.request.AuthenticationRequest;
import io.quarkus.security.identity.request.TokenAuthenticationRequest;
import jakarta.enterprise.context.ApplicationScoped;

/**
 * Adapts the standard gRPC Authorization metadata to Quarkus token
 * authentication. Signature and claim validation remain the responsibility
 * of the configured Quarkus JWT identity provider.
 */
@ApplicationScoped
public class GrpcBearerTokenSecurityMechanism implements GrpcSecurityMechanism {

    static final Metadata.Key<String> AUTHORIZATION_METADATA_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private static final String BEARER_PREFIX = "Bearer ";

    @Override
    public boolean handles(Metadata metadata) {
        return metadata.get(AUTHORIZATION_METADATA_KEY) != null;
    }

    @Override
    public AuthenticationRequest createAuthenticationRequest(Metadata metadata) {
        String authorization = metadata.get(AUTHORIZATION_METADATA_KEY);
        if (authorization == null
                || !authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
            throw new AuthenticationFailedException("A Bearer token is required");
        }

        String token = authorization.substring(BEARER_PREFIX.length()).trim();
        if (token.isEmpty() || token.chars().anyMatch(Character::isWhitespace)) {
            throw new AuthenticationFailedException("The Bearer token is malformed");
        }

        return new TokenAuthenticationRequest(new TokenCredential(token, "Bearer"));
    }
}
