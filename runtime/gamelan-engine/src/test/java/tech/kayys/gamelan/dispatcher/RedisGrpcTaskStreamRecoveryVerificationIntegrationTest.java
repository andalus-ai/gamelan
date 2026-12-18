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

/** Verifies recovery claims against the exact persisted Redis assignment envelope. */
@Testcontainers(disabledWithoutDocker = true)
class RedisGrpcTaskStreamRecoveryVerificationIntegrationTest {

    private static final String EXECUTOR = "executor/recovery";
    private static final String TASK_ID = "workflow-9:node-3:1";
    private static final String LEASE_ID = "lease-recovery";
    private static final String TOKEN = "9223372036854775807";
    private static final String GROUP = "gamelan-grpc-stream";
    private static final String CONSUMER = "recovery-consumer";

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private RedisGrpcTaskStreamKeyspace keyspace;
    private DispatchContext context;
    private String messageId;

    @BeforeEach
    void createPendingAssignment() throws Exception {
        redis("FLUSHDB");
        keyspace = RedisGrpcTaskStreamKeyspace.forTask(
                TASK_ID, EXECUTOR, RedisGrpcTaskStreamKeyspace.DEFAULT_PARTITION_COUNT);
        context = new DispatchContext(LEASE_ID, Long.MAX_VALUE);
        redis("XGROUP", "CREATE", keyspace.streamKey(), GROUP, "0", "MKSTREAM");
        eval(RedisGrpcTaskStreamScripts.assignScript(), "4",
                keyspace.streamKey(), keyspace.ownerKey(), keyspace.messageKey(), keyspace.assignmentKey(),
                "payload", EXECUTOR, LEASE_ID, TOKEN, TASK_ID);
        messageId = redis("GET", keyspace.messageKey()).trim();
        redis("XREADGROUP", "GROUP", GROUP, CONSUMER, "COUNT", "1", "STREAMS", keyspace.streamKey(), ">");
    }

    @Test
    void exactClaimedEntryAndAssignmentEnvelopeAreAccepted() throws Exception {
        String result = eval(RedisGrpcTaskStreamScripts.recoveryVerifyCommand(
                keyspace, EXECUTOR, context, TASK_ID, messageId).toArray(String[]::new));
        assertTrue(result.startsWith("1\n"), result);
        assertEquals("1", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
    }

    @Test
    void staleOrMismatchedEnvelopeIsRejectedWithoutAcknowledgingOrDeleting() throws Exception {
        String staleToken = eval(RedisGrpcTaskStreamScripts.recoveryVerifyCommand(
                keyspace, EXECUTOR, new DispatchContext(LEASE_ID, Long.MAX_VALUE - 1),
                TASK_ID, messageId).toArray(String[]::new));
        String wrongTask = eval(RedisGrpcTaskStreamScripts.recoveryVerifyCommand(
                keyspace, EXECUTOR, context, "another-task", messageId).toArray(String[]::new));
        String wrongMessage = eval(RedisGrpcTaskStreamScripts.recoveryVerifyCommand(
                keyspace, EXECUTOR, context, TASK_ID, "9999999999999-0").toArray(String[]::new));

        assertTrue(staleToken.contains("assignment context mismatch"), staleToken);
        assertTrue(wrongTask.contains("task id mismatch"), wrongTask);
        assertTrue(wrongMessage.contains("message id mismatch"), wrongMessage);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals(messageId, redis("GET", keyspace.messageKey()).trim());
        assertEquals(TOKEN, redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals("1", redis("XPENDING", keyspace.streamKey(), GROUP).split("\\n")[0]);
    }

    private static String eval(String... args) throws IOException, InterruptedException {
        String[] command = new String[args.length + 3];
        command[0] = "redis-cli";
        command[1] = "--raw";
        command[2] = "EVAL";
        System.arraycopy(args, 0, command, 3, args.length);
        return execute(command);
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        String[] command = new String[args.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        return execute(command);
    }

    private static String execute(String[] command) throws IOException, InterruptedException {
        var result = REDIS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout();
    }
}
