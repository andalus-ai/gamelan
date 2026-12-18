package tech.kayys.gamelan.engine.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.quarkus.grpc.GlobalInterceptor;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tech.kayys.gamelan.security.GamelanConfig;
import tech.kayys.gamelan.engine.context.RequestContext;

/**
 * Captures non-authoritative gRPC correlation metadata.
 *
 * <p>Tenant identity is deliberately not read from {@code x-tenant-id}.
 * A caller-controlled metadata value is not an authentication credential.
 * A verified authentication/gateway bridge must populate RequestContext
 * before a multi-tenant service operation is allowed to proceed.</p>
 */
@GlobalInterceptor
@ApplicationScoped
public class GrpcTenantInterceptor implements ServerInterceptor {

    static final Metadata.Key<String> REQUEST_ID_METADATA_KEY =
            Metadata.Key.of("x-request-id", Metadata.ASCII_STRING_MARSHALLER);

    @Inject
    RequestContext requestContext;

    @Inject
    GamelanConfig config;

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(
            ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {

        String requestId = headers.get(REQUEST_ID_METADATA_KEY);
        if (requestId != null && !requestId.isBlank()) {
            requestContext.setRequestId(requestId);
        }

        if (!config.isMultiTenancyEnabled() && !requestContext.hasTenant()) {
            requestContext.setTenantId(config.getDefaultTenant());
        }

        return Contexts.interceptCall(Context.current(), call, headers, next);
    }
}
