package tech.kayys.gamelan.runtime.grpc;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Set;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.grpc.AuthenticatedRequestContext;
import tech.kayys.gamelan.engine.grpc.ExecutorRoleRequired;



class ExecutorServiceAuthorizationTest {

    @Test
    void everyExecutorRpcRequiresExecutorRole() throws Exception {
        Set<String> protectedMethods = Set.of(
                "registerExecutor",
                "unregisterExecutor",
                "heartbeat",
                "streamTasks",
                "acknowledgeTask",
                "reportResults",
                "executeStream");

        for (Method method : ExecutorServiceImpl.class.getDeclaredMethods()) {
            if (Modifier.isPublic(method.getModifiers()) && protectedMethods.contains(method.getName())) {
                ExecutorRoleRequired role = method.getAnnotation(ExecutorRoleRequired.class);
                assertNotNull(role, () -> method.getName() + " must require an executor role");
                AuthenticatedRequestContext context = method.getAnnotation(AuthenticatedRequestContext.class);
                assertNotNull(context, () -> method.getName() + " must populate authenticated request context");
            }
        }
    }
}
