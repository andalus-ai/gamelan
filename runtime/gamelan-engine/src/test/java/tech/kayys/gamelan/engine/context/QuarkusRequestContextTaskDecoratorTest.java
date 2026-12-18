package tech.kayys.gamelan.engine.context;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;

import io.quarkus.arc.Arc;
import io.quarkus.test.junit.QuarkusTest;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.mutiny.subscription.Cancellable;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import tech.kayys.gamelan.engine.tenant.TenantId;
import tech.kayys.gamelan.sdk.executor.core.ExecutorTaskContextDecorator;

@QuarkusTest
class QuarkusRequestContextTaskDecoratorTest {

    @Inject
    QuarkusRequestContextTaskDecorator decorator;

    @Inject
    Instance<RequestContext> requestContexts;

    @Inject
    ExecutorTaskContextDecorator executorTaskContextDecorator;

    @Test
    void executorAdapterIsDiscoveredAndDelegatesToRequestContextDecorator() {
        RequestContextSnapshot expected = snapshot("request-executor", "tenant-executor", "user-executor");
        RequestContextSnapshot previous = activeSnapshotOrNull();

        String tenant = executorTaskContextDecorator.withContext(expected, () ->
                Uni.createFrom().item(() -> {
                    assertIdentity(expected);
                    return requestContexts.get().getTenantId().orElseThrow().value();
                }))
                .await().indefinitely();

        assertEquals("tenant-executor", tenant);
        assertRestored(previous);
    }

    @Test
    void nestedScopeRestoresPreviousIdentity() throws Exception {
        RequestContextSnapshot outer = snapshot("request-outer", "tenant-outer", "user-outer");
        RequestContextSnapshot inner = snapshot("request-inner", "tenant-inner", "user-inner");

        RequestContextSnapshot previous = activeSnapshotOrNull();

        decorator.call(outer, () -> {
            assertIdentity(outer);

            decorator.call(inner, () -> {
                assertIdentity(inner);
                return null;
            });

            assertIdentity(outer);
            return null;
        });

        assertRestored(previous);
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


    @Test
    void mutinyPipelinePropagatesSnapshotAcrossThreadHopAndCleansUp() {
        RequestContextSnapshot expected = snapshot("request-reactive", "tenant-reactive", "user-reactive");
        RequestContextSnapshot previous = activeSnapshotOrNull();

        String tenant = decorator.withContext(expected, () -> Uni.createFrom().item("start")
                .emitOn(Infrastructure.getDefaultExecutor())
                .map(ignored -> {
                    assertIdentity(expected);
                    return requestContexts.get().getTenantId().orElseThrow().value();
                }))
                .await().indefinitely();

        assertEquals("tenant-reactive", tenant);
        assertRestored(previous);
    }

    @Test
    void mutinyPipelineCleansUpAfterFailure() {
        RequestContextSnapshot expected = snapshot("request-failure", "tenant-failure", "user-failure");
        RequestContextSnapshot previous = activeSnapshotOrNull();

        assertThrows(IllegalStateException.class, () -> decorator.withContext(expected, () ->
                Uni.createFrom().item("start")
                        .emitOn(Infrastructure.getDefaultExecutor())
                        .flatMap(ignored -> {
                            assertIdentity(expected);
                            return Uni.createFrom().failure(new IllegalStateException("expected"));
                        })
                        .onFailure().invoke(ignored -> assertIdentity(expected)))
                .await().indefinitely());

        assertRestored(previous);
    }

    @Test
    void mutinyPipelineCleansUpAfterCancellation() {
        RequestContextSnapshot expected = snapshot("request-cancel", "tenant-cancel", "user-cancel");
        RequestContextSnapshot previous = activeSnapshotOrNull();

        Cancellable cancellable = decorator.withContext(expected, () -> Uni.createFrom().<Void>nothing())
                .subscribe().with(ignored -> { }, failure -> {
                    throw new AssertionError("Unexpected failure", failure);
                });

        assertTrue(Arc.container().requestContext().isActive());
        cancellable.cancel();
        assertRestored(previous);
    }

    private RequestContextSnapshot activeSnapshotOrNull() {
        if (!Arc.container().requestContext().isActive()) {
            return null;
        }
        return requestContexts.get().snapshot();
    }

    private void assertRestored(RequestContextSnapshot expected) {
        if (expected == null) {
            assertFalse(Arc.container().requestContext().isActive());
        } else {
            assertTrue(Arc.container().requestContext().isActive());
            assertIdentity(expected);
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
