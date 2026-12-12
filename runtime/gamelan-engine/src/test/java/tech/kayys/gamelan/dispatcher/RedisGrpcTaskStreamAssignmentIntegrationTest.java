package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the v2 assignment Lua script against Redis to verify its idempotency and
 * the atomic owner/message index writes.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisGrpcTaskStreamAssignmentIntegrationTest {

    private static final String EXECUTOR = "executor/a";
    private static final String TASK_ID = "workflow-1:node-2:1";

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private RedisGrpcTaskStreamKeyspace keyspace;

    @BeforeEach
    void resetRedis() throws Exception {
        redis("FLUSHDB");
        keyspace = RedisGrpcTaskStreamKeyspace.forTask(TASK_ID, EXECUTOR,
                RedisGrpcTaskStreamKeyspace.DEFAULT_PARTITION_COUNT);
    }

    @Test
    void assignmentAtomicallyCreatesInboxEntryOwnerAndMessageIndex() throws Exception {
        String result = assign("{\\"task\\":1}", EXECUTOR);

        assertEquals("1", result.split("\\n")[0]);
        String messageId = result.split("\\n")[1];
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals(messageId, redis("GET", keyspace.messageKey()).trim());
        assertEquals("1", redis("XLEN", keyspace.streamKey()).trim());
    }

    @Test
    void duplicateAssignmentDoesNotAppendAnotherInboxEntryOrReplaceOwner() throws Exception {
        String first = assign("{\\"task\\":1}", EXECUTOR);
        String second = assign("{\\"task\\":2}", "other-executor");

        assertEquals("1", first.split("\\n")[0]);
        assertEquals("0", second.split("\\n")[0]);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals("1", redis("XLEN", keyspace.streamKey()).trim());
    }

    private String assign(String payload, String executor) throws Exception {
        return redis(
                "EVAL",
                RedisGrpcTaskStreamScripts.assignScript(),
                "3",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                payload,
                executor).trim();
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        String[] command = new String[args.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        var result = REDIS.execInContainer(command);
        org.junit.jupiter.api.Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout();
    }
}
