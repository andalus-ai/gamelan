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
 *
 * <p>Quarkus 4 authentication requests support mutable request attributes.
 * Keep those attributes on the request instance so security extensions can
 * attach context without changing the bearer credential itself.</p>
 */
public final class GrpcBearerTokenAuthenticationRequest implements AuthenticationRequest {

    private final TokenCredential credential;
    private final Map<String, Object> attributes = new HashMap<>();

    public GrpcBearerTokenAuthenticationRequest(TokenCredential credential) {
        this.credential = Objects.requireNonNull(credential, "credential");
    }

    public TokenCredential credential() {
        return credential;
    }

    @Override
    public synchronized Map<String, Object> getAttributes() {
        return Collections.unmodifiableMap(new HashMap<>(attributes));
    }

    @Override
    public synchronized void setAttribute(String name, Object value) {
        Objects.requireNonNull(name, "name");
        if (value == null) {
            attributes.remove(name);
        } else {
            attributes.put(name, value);
        }
    }
}
