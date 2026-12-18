package tech.kayys.gamelan.engine.grpc;

import static java.lang.annotation.ElementType.METHOD;
import static java.lang.annotation.ElementType.TYPE;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import jakarta.interceptor.InterceptorBinding;

/**
 * Populate the portable request context from the authenticated gRPC JWT.
 * This binding must only be used on gRPC methods that also require authentication.
 */
@InterceptorBinding
@Retention(RUNTIME)
@Target({ TYPE, METHOD })
public @interface AuthenticatedRequestContext {
}
