package tech.kayys.gamelan.engine.grpc;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.quarkus.security.credential.TokenCredential;
import io.quarkus.security.identity.request.AuthenticationRequest;

/**
 * Authentication request for JWTs received through gRPC metadata.
 *
 * <p>This is deliberately distinct from HTTP token authentication requests:
 * gRPC uses its own identity provider and SmallRye JWT parser because the
 * separate gRPC server does not run the HTTP authentication mechanism.</p>
 */
public record GrpcBearerTokenAuthenticationRequest(
        TokenCredential credential,
        Map<String, Object> attributes) implements AuthenticationRequest {

    /**
     * Retains the original one-argument construction API.
     */
    public GrpcBearerTokenAuthenticationRequest(TokenCredential credential) {
        this(credential, new ConcurrentHashMap<>());
    }

    public GrpcBearerTokenAuthenticationRequest {
        Objects.requireNonNull(credential, "credential must not be null");
        attributes = new ConcurrentHashMap<>(
                Objects.requireNonNull(attributes, "attributes must not be null"));
    }

    /**
     * Avoid exposing the mutable backing map through the record accessor.
     */
    @Override
    public Map<String, Object> attributes() {
        return getAttributes();
    }

    @Override
    public void setAttribute(String name, Object value) {
        Objects.requireNonNull(name, "attribute name must not be null");
        if (value == null) {
            attributes.remove(name);
        } else {
            attributes.put(name, value);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String name) {
        return (T) attributes.get(name);
    }

    @Override
    public Map<String, Object> getAttributes() {
        return Collections.unmodifiableMap(new HashMap<>(attributes));
    }
}
