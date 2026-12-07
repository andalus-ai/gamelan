package tech.kayys.gamelan.runtime.grpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Set;

import org.junit.jupiter.api.Test;

import jakarta.annotation.security.RolesAllowed;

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
                RolesAllowed roles = method.getAnnotation(RolesAllowed.class);
                assertNotNull(roles, () -> method.getName() + " must require an executor role");
                assertArrayEquals(new String[] { "gamelan-executor" }, roles.value());
            }
        }
    }
}
