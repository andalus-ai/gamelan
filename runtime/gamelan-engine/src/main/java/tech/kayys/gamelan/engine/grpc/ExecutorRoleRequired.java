package tech.kayys.gamelan.engine.grpc;

import static java.lang.annotation.ElementType.METHOD;
import static java.lang.annotation.ElementType.TYPE;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import jakarta.interceptor.InterceptorBinding;

/**
 * Requires the authenticated caller to hold the executor workload role.
 *
 * <p>This is deliberately a CDI authorization binding rather than a Jakarta
 * method-security annotation: generated gRPC service hierarchies may already
 * carry Quarkus security metadata.</p>
 */
@InterceptorBinding
@Retention(RUNTIME)
@Target({ TYPE, METHOD })
public @interface ExecutorRoleRequired {
}
