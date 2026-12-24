package tech.kayys.gamelan.scheduler.redis;

import java.time.Duration;
import java.util.Map;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

/**
 * Supplies an isolated real Redis instance to the adapter-level lifecycle test.
 */
public class RedisTaskQueueTestResource implements QuarkusTestResourceLifecycleManager {

    private static volatile GenericContainer<?> redis;

    @Override
    public Map<String, String> start() {
        redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                .withCommand("sh", "-c", "mkdir -p /data && redis-server --appendonly yes --appendfsync always --dir /data --daemonize yes && tail -f /dev/null")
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
                "quarkus.redis.devservices.enabled", "false",
                "quarkus.redis.hosts",
                "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379));
    }

    /**
     * Restarts the Redis server process without replacing its container or data
     * directory. AOF is enabled with appendfsync=always to verify server restart.
     */
    public static void restartRedisProcess() {
        GenericContainer<?> container = redis;
        if (container == null || !container.isRunning()) {
            throw new IllegalStateException("Redis test container is not running");
        }
        try {
            // SHUTDOWN SAVE closes the redis-cli connection; a client-side error
            // is acceptable when Redis has successfully stopped.
            container.execInContainer("redis-cli", "SHUTDOWN", "SAVE");
        } catch (java.io.IOException | InterruptedException error) {
            if (error instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while stopping Redis", error);
            }
        }
        try {
            var start = container.execInContainer("sh", "-c",
                    "redis-server --appendonly yes --appendfsync always --dir /data --daemonize yes");
            if (start.getExitCode() != 0) {
                throw new IllegalStateException("Unable to restart Redis: " + start.getStderr());
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                var ping = container.execInContainer("redis-cli", "PING");
                if (ping.getExitCode() == 0 && "PONG".equals(ping.getStdout().trim())) {
                    return;
                }
                Thread.sleep(50);
            }
            throw new IllegalStateException("Redis did not become ready after process restart");
        } catch (java.io.IOException error) {
            throw new IllegalStateException("Unable to restart Redis process", error);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for Redis restart", error);
        }
    }
    @Override
    public void stop() {
        if (redis != null) {
            redis.stop();
        }
    }
}
