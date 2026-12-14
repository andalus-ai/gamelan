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
 * the atomic owner/message/context index writes.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisGrpcTaskStreamAssignmentIntegrationTest {

    private static final String EXECUTOR = "executor/a";
    private static final String TASK_ID = "workflow-1:node-2:1";
    private static final String FENCING_TOKEN = "9223372036854775807";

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
    void assignmentAtomicallyCreatesInboxEntryOwnerMessageAndExactFencingContext() throws Exception {
        String result = assign("payload-one", EXECUTOR, "lease-123", LARGE_FENCING_TOKEN);

        assertEquals("1", result.split("\\n")[0]);
        String messageId = result.split("\\n")[1];
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals(messageId, redis("GET", keyspace.messageKey()).trim());
        assertEquals(EXECUTOR, redis("HGET", keyspace.assignmentKey(), "executorId").trim());
        assertEquals("lease-123", redis("HGET", keyspace.assignmentKey(), "leaseId").trim());
        assertEquals(Long.toString(LARGE_FENCING_TOKEN),
                redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals(messageId, redis("HGET", keyspace.assignmentKey(), "messageId").trim());
        assertEquals("1", redis("XLEN", keyspace.streamKey()).trim());
        assertEquals(EXECUTOR, redis("HGET", keyspace.assignmentKey(), "executorId").trim());
        assertEquals("lease-42", redis("HGET", keyspace.assignmentKey(), "leaseId").trim());
        assertEquals(FENCING_TOKEN, redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals(messageId, redis("HGET", keyspace.assignmentKey(), "messageId").trim());
        assertEquals(TASK_ID, redis("HGET", keyspace.assignmentKey(), "taskId").trim());
    }

    @Test
    void duplicateAssignmentDoesNotAppendAnotherInboxEntryOrReplaceOwnershipContext() throws Exception {
        String first = assign("payload-one", EXECUTOR, "lease-123", LARGE_FENCING_TOKEN);
        String second = assign("payload-two", "other-executor", "lease-456", 10L);

        assertEquals("1", first.split("\\n")[0]);
        assertEquals("0", second.split("\\n")[0]);
        assertEquals(EXECUTOR, redis("GET", keyspace.ownerKey()).trim());
        assertEquals("lease-123", redis("HGET", keyspace.assignmentKey(), "leaseId").trim());
        assertEquals(Long.toString(LARGE_FENCING_TOKEN),
                redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals("1", redis("XLEN", keyspace.streamKey()).trim());
        assertEquals("lease-42", redis("HGET", keyspace.assignmentKey(), "leaseId").trim());
        assertEquals(FENCING_TOKEN, redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
        assertEquals(TASK_ID, redis("HGET", keyspace.assignmentKey(), "taskId").trim());
    }

    @Test
    void unfencedAssignmentPersistsExplicitLegacyContext() throws Exception {
        assign("payload-one", EXECUTOR, "", "0");

        assertEquals("", redis("HGET", keyspace.assignmentKey(), "leaseId").trim());
        assertEquals("0", redis("HGET", keyspace.assignmentKey(), "fencingToken").trim());
    }

    private String assign(String payload, String executor, String leaseId, String fencingToken) throws Exception {
        return redis(
                "EVAL",
                RedisGrpcTaskStreamScripts.assignScript(),
                "4",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                keyspace.assignmentKey(),
                payload,
                executor,
                leaseId,
                fencingToken,
                TASK_ID).trim();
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
