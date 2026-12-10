package tech.kayys.gamelan.scheduler.redis;

import java.util.Map;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/**
 * Supplies an isolated real Redis instance to the adapter-level lifecycle test.
 */
public class RedisTaskQueueTestResource implements QuarkusTestResourceLifecycleManager {

    private GenericContainer<?> redis;

    @Override
    public Map<String, String> start() {
        redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                .withExposedPorts(6379);
        redis.start();
        // Keep the fixture deterministic even if the container runtime reuses a
        // previously created container or Redis volume between test executions.
        try {
            var flush = redis.execInContainer("redis-cli", "FLUSHDB");
            if (flush.getExitCode() != 0 || !"OK".equals(flush.getStdout().trim())) {
                throw new IllegalStateException(
                        "Unable to reset isolated Redis test database: " + flush.getStderr());
            }
        } catch (java.io.IOException | InterruptedException error) {
            if (error instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("Unable to initialize isolated Redis test database", error);
        }
        return Map.of(
                // RedisTaskQueue is an enabled CDI alternative only in Redis mode.
                // Without this build-time property @IfBuildProperty vetoes the bean
                // and the integration test cannot inject the adapter.
                "gamelan.scheduler.mode", "redis",
                "gamelan.task-worker.enabled", "false",
                // The production Redis adapter is conditionally enabled; this test explicitly exercises it.
                "gamelan.scheduler.mode", "redis",
                "quarkus.redis.devservices.enabled", "false",
                "quarkus.redis.hosts",
                "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379));
    }

    @Override
    public void stop() {
        if (redis != null) {
            redis.stop();
        }
    }
}
