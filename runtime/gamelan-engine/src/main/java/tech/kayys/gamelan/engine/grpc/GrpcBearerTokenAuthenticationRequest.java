package tech.kayys.gamelan.engine.grpc;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import io.quarkus.security.credential.TokenCredential;
import io.quarkus.security.identity.request.AuthenticationRequest;

/**
 * Authentication request for JWTs received through gRPC metadata.
 *
 * <p>This is deliberately distinct from HTTP token authentication requests:
 * gRPC uses its own identity provider and SmallRye JWT parser because the
 * separate gRPC server does not run the HTTP authentication mechanism.</p>
 */
public final class GrpcBearerTokenAuthenticationRequest implements AuthenticationRequest {

    private final TokenCredential credential;
    private final Map<String, Object> attributes = new HashMap<>();

    public GrpcBearerTokenAuthenticationRequest(TokenCredential credential) {
        this.credential = Objects.requireNonNull(credential, "credential must not be null");
    }

    /**
     * Retains the record-style accessor used by existing callers.
     */
    public TokenCredential credential() {
        return credential;
    }

    @Override
    public synchronized void setAttribute(String name, Object value) {
        Objects.requireNonNull(name, "attribute name must not be null");
        if (value == null) {
            attributes.remove(name);
        } else {
            attributes.put(name, value);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public synchronized <T> T getAttribute(String name) {
        return (T) attributes.get(name);
    }

    @Override
    public synchronized Map<String, Object> getAttributes() {
        return Collections.unmodifiableMap(new HashMap<>(attributes));
    }
}
