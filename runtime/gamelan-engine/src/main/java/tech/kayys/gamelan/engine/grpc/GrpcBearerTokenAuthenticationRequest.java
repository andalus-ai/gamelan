package tech.kayys.gamelan.engine.grpc;

import java.util.Collections;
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
 *
 * <p>Quarkus 4 authentication requests support mutable request attributes.
 * Keep those attributes on the request instance so security extensions can
 * attach context without changing the bearer credential itself.</p>
 */
public final class GrpcBearerTokenAuthenticationRequest implements AuthenticationRequest {

    private final TokenCredential credential;
    private final Map<String, Object> attributes;

    /**
     * Retains the original one-argument construction API.
     */
    public GrpcBearerTokenAuthenticationRequest(TokenCredential credential) {
        this(credential, Map.of());
    }

    /**
     * Retains the original credential-and-attributes construction API.
     */
    public GrpcBearerTokenAuthenticationRequest(
            TokenCredential credential,
            Map<String, Object> attributes) {
        this.credential = Objects.requireNonNull(credential, "credential must not be null");
        this.attributes = new ConcurrentHashMap<>(
                Objects.requireNonNull(attributes, "attributes must not be null"));
    }

    public TokenCredential credential() {
        return credential;
    }

    /**
     * Retains the former record-style attributes accessor.
     */
    public Map<String, Object> attributes() {
        return getAttributes();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String name) {
        return (T) attributes.get(name);
    }

    @Override
    public Map<String, Object> getAttributes() {
        return Collections.unmodifiableMap(new ConcurrentHashMap<>(attributes));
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
}
