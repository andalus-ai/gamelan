package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Exercises ownership verification and completion against Redis, including
 * stale-context rejection and atomic cleanup of all per-task indexes.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisGrpcTaskStreamLifecycleIntegrationTest {

    private static final String EXECUTOR = "executor/a";
    private static final String TASK_ID = "workflow-1:node-2:1";
    private static final String LEASE_ID = "lease-42";
    private static final String TOKEN = "9223372036854775807";
    private static final String GROUP = "gamelan-grpc-stream";
    private static final String CONSUMER = "executor-a-test";
    private static final long ACKNOWLEDGED_AT = 1_700_000_000_000L;

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private RedisGrpcTaskStreamKeyspace keyspace;
    private DispatchContext context;

    @BeforeEach
    void preparePendingAssignment() throws Exception {
        redis("FLUSHDB");
        keyspace = RedisGrpcTaskStreamKeyspace.forTask(
                TASK_ID, EXECUTOR, RedisGrpcTaskStreamKeyspace.DEFAULT_PARTITION_COUNT);
        context = new DispatchContext(LEASE_ID, Long.MAX_VALUE);
        redis("XGROUP", "CREATE", keyspace.streamKey(), GROUP, "0", "MKSTREAM");
        redis(
                "EVAL",
                RedisGrpcTaskStreamScripts.assignScript(),
                "4",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                keyspace.assignmentKey(),
                "payload",
                EXECUTOR,
                LEASE_ID,
                TOKEN,
                TASK_ID);
        redis("XREADGROUP", "GROUP", GROUP, CONSUMER, "COUNT", "1", "STREAMS", keyspace.streamKey(), ">");
        redis(
                "EVAL",
                RedisGrpcTaskStreamScripts.acknowledgeScript(),
                "3",
                keyspace.ownerKey(),
                keyspace.assignmentKey(),
                keyspace.inFlightKey(),
                EXECUTOR,
                LEASE_ID,
                TOKEN,
                Long.toString(ACKNOWLEDGED_AT),
                TASK_ID);
    }

    @Test
    void verifyAcceptsExactOwnerLeaseAndFencingToken() throws Exception {
        assertEquals("1", redis(RedisGrpcTaskStreamScripts.verifyCommand(
                keyspace, EXECUTOR, context).toArray(String[]::new)).trim());
    }

    @Test
    void verifyRejectsStaleTokenAndDifferentExecutor() throws Exception {
        String stale = redis(RedisGrpcTaskStreamScripts.verifyCommand(
                keyspace, EXECUTOR, new DispatchContext(LEASE_ID, Long.MAX_VALUE - 1))
                .toArray(String[]::new));
        String wrongExecutor = redis(RedisGrpcTaskStreamScripts.verifyCommand(
                keyspace, "other-executor", context).toArray(String[]::new));

        assertTrue(stale.contains("assignment context mismatch"), stale);
        assertTrue(wrongExecutor.contains("owner mismatch"), wrongExecutor);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals(TOKEN, redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals("1", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
    }

    @Test
    void completionAcknowledgesAndCleansAllOwnershipIndexesAtomically() throws Exception {
        String result = redis(RedisGrpcTaskStreamScripts.completeCommand(
                keyspace, GROUP, EXECUTOR, context, TASK_ID).toArray(String[]::new));

        assertEquals("1", result.split("\\n")[0]);
        assertEquals("1", result.split("\\n")[1]);
        assertEquals("", redis("GET", keyspace.ownerKey()).trim());
        assertEquals("", redis("GET", keyspace.messageKey()).trim());
        assertEquals("0", redis("EXISTS", keyspace.assignmentKey()).trim());
        assertEquals("", redis("ZSCORE", keyspace.inFlightKey(), TASK_ID).trim());
        assertEquals("0", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
    }

    @Test
    void staleCompletionLeavesPendingEntryAndOwnershipIndexesUntouched() throws Exception {
        String result = redis(RedisGrpcTaskStreamScripts.completeCommand(
                keyspace, GROUP, EXECUTOR,
                new DispatchContext(LEASE_ID, Long.MAX_VALUE - 1), TASK_ID).toArray(String[]::new));

        assertTrue(result.contains("assignment context mismatch"), result);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals(TOKEN, redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals("1", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
        assertEquals((double) ACKNOWLEDGED_AT,
                Double.parseDouble(redis("ZSCORE", keyspace.inFlightKey(), TASK_ID).trim()));
    }

    @Test
    void completionRejectsAnotherExecutorWithoutCleaningOwnership() throws Exception {
        String result = redis(RedisGrpcTaskStreamScripts.completeCommand(
                keyspace, GROUP, "other-executor", context, TASK_ID).toArray(String[]::new));

        assertTrue(result.contains("owner mismatch"), result);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals("1", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        String[] commandArgs = args;
        // Command builders return [Lua script, numkeys, keys..., argv...].
        // redis-cli requires EVAL before that payload; otherwise it treats the
        // Lua source as a command name and Redis reports an unknown command.
        if (args.length > 1 && (args[0].stripLeading().startsWith("--") || args[0].stripLeading().startsWith("local "))) {
            commandArgs = new String[args.length + 1];
            commandArgs[0] = "EVAL";
            System.arraycopy(args, 0, commandArgs, 1, args.length);
        }

        String[] command = new String[commandArgs.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(commandArgs, 0, command, 2, commandArgs.length);
        var result = REDIS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout();
    }
}
