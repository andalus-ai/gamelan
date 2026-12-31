package tech.kayys.gamelan.engine.grpc;

import java.util.Set;

import org.eclipse.microprofile.jwt.JsonWebToken;

import io.quarkus.security.AuthenticationFailedException;
import io.quarkus.security.identity.AuthenticationRequestContext;
import io.quarkus.security.identity.IdentityProvider;
import io.quarkus.security.identity.SecurityIdentity;
import io.quarkus.security.runtime.QuarkusSecurityIdentity;
import io.smallrye.jwt.auth.principal.JWTParser;
import io.smallrye.jwt.auth.principal.ParseException;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Verifies gRPC bearer tokens and maps their verified claims to a Quarkus
 * SecurityIdentity. JWT signature, expiry, issuer and other configured
 * validation rules are enforced by SmallRye JWT's parser.
 */
@ApplicationScoped
public class GrpcBearerTokenIdentityProvider
        implements IdentityProvider<GrpcBearerTokenAuthenticationRequest> {

    @Inject
    JWTParser jwtParser;

    @Override
    public Class<GrpcBearerTokenAuthenticationRequest> getRequestType() {
        return GrpcBearerTokenAuthenticationRequest.class;
    }

    @Override
    public Uni<SecurityIdentity> authenticate(
            GrpcBearerTokenAuthenticationRequest request,
            AuthenticationRequestContext context) {
        return context.runBlocking(() -> {
            final JsonWebToken jwt;
            try {
                jwt = jwtParser.parse(request.credential().getToken());
            } catch (ParseException failure) {
                throw new AuthenticationFailedException("The gRPC bearer token is invalid", failure);
            }

            QuarkusSecurityIdentity.Builder identity = QuarkusSecurityIdentity.builder()
                    .setPrincipal(jwt)
                    .addCredential(request.credential());

            Set<String> groups = jwt.getGroups();
            if (groups != null) {
                groups.stream()
                        .filter(group -> group != null && !group.isBlank())
                        .forEach(identity::addRole);
            }

            return identity.build();
        });
    }
}
