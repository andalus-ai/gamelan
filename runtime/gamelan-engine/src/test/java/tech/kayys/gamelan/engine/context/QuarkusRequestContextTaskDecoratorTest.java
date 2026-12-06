package tech.kayys.gamelan.engine.context;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;

import io.quarkus.arc.Arc;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.tenant.TenantId;

@QuarkusTest
class QuarkusRequestContextTaskDecoratorTest {

    @Inject
    QuarkusRequestContextTaskDecorator decorator;

    @Inject
    Instance<RequestContext> requestContexts;

    @Test
    void nestedScopeRestoresPreviousIdentity() throws Exception {
        RequestContextSnapshot outer = snapshot("request-outer", "tenant-outer", "user-outer");
        RequestContextSnapshot inner = snapshot("request-inner", "tenant-inner", "user-inner");

        assertFalse(Arc.container().requestContext().isActive());

        decorator.call(outer, () -> {
            assertIdentity(outer);

            decorator.call(inner, () -> {
                assertIdentity(inner);
                return null;
            });

            assertIdentity(outer);
            return null;
        });

        assertFalse(Arc.container().requestContext().isActive());
    }

    @Test
    void decoratedTasksDoNotLeakIdentityWhenWorkerThreadIsReused() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            RequestContextSnapshot first = snapshot("request-a", "tenant-a", "user-a");
            RequestContextSnapshot second = snapshot("request-b", "tenant-b", "user-b");

            Future<String> firstTenant = executor.submit(decorator.wrap(first,
                    () -> requestContexts.get().getTenantId().orElseThrow().value()));
            Future<String> secondTenant = executor.submit(decorator.wrap(second,
                    () -> requestContexts.get().getTenantId().orElseThrow().value()));
            Future<Boolean> contextLeaked = executor.submit(
                    () -> Arc.container().requestContext().isActive());

            assertEquals("tenant-a", firstTenant.get());
            assertEquals("tenant-b", secondTenant.get());
            assertFalse(contextLeaked.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void decoratedTasksKeepConcurrentTenantIdentitiesIsolated() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            RequestContextSnapshot first = snapshot("request-a", "tenant-a", "user-a");
            RequestContextSnapshot second = snapshot("request-b", "tenant-b", "user-b");

            Future<String> firstResult = executor.submit(decorator.wrap(first, () -> {
                assertIdentity(first);
                return requestContexts.get().getTenantId().orElseThrow().value();
            }));
            Future<String> secondResult = executor.submit(decorator.wrap(second, () -> {
                assertIdentity(second);
                return requestContexts.get().getTenantId().orElseThrow().value();
            }));

            assertEquals("tenant-a", firstResult.get());
            assertEquals("tenant-b", secondResult.get());
        } finally {
            executor.shutdownNow();
        }
    }

    private void assertIdentity(RequestContextSnapshot expected) {
        RequestContext actual = requestContexts.get();
        assertEquals(expected.requestId(), actual.getRequestId());
        assertEquals(expected.tenantId(), actual.getTenantId());
        assertEquals(expected.userId(), actual.getUserId());
    }

    private static RequestContextSnapshot snapshot(String requestId, String tenantId, String userId) {
        return new RequestContextSnapshot(
                requestId,
                java.util.Optional.of(TenantId.of(tenantId)),
                java.util.Optional.of(userId));
    }
}
