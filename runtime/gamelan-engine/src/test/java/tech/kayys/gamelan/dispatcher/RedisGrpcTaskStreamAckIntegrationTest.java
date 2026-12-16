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

@Testcontainers(disabledWithoutDocker = true)
class RedisGrpcTaskStreamAckIntegrationTest {

    private static final String EXECUTOR = "executor/a";
    private static final String TASK_ID = "workflow-1:node-2:1";
    private static final String LEASE_ID = "lease-42";
    private static final String FENCING_TOKEN = "9223372036854775807";
    private static final long ACKNOWLEDGED_AT = 1_700_000_000_000L;

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    private RedisGrpcTaskStreamKeyspace keyspace;

    @BeforeEach
    void resetRedis() throws Exception {
        redis("FLUSHDB");
        keyspace = RedisGrpcTaskStreamKeyspace.forTask(
                TASK_ID, EXECUTOR, RedisGrpcTaskStreamKeyspace.DEFAULT_PARTITION_COUNT);
        assign();
    }

    @Test
    void acknowledgementAtomicallyValidatesOwnershipAndRecordsInFlightLease() throws Exception {
        assertEquals("1", acknowledge(EXECUTOR, LEASE_ID, FENCING_TOKEN).trim());
        assertEquals(Long.toString(ACKNOWLEDGED_AT),
                redis("ZSCORE", keyspace.inFlightKey(), TASK_ID).trim());
    }

    @Test
    void acknowledgementRejectsStaleFencingTokenWithoutChangingInFlightState() throws Exception {
        String result = acknowledge(EXECUTOR, LEASE_ID, "9223372036854775806");

        assertTrue(result.contains("assignment context mismatch"), result);
        assertEquals("", redis("ZSCORE", keyspace.inFlightKey(), TASK_ID).trim());
    }

    @Test
    void acknowledgementRejectsDifferentExecutorWithoutChangingInFlightState() throws Exception {
        String result = acknowledge("other-executor", LEASE_ID, FENCING_TOKEN);

        assertTrue(result.contains("owner mismatch"), result);
        assertEquals("", redis("ZSCORE", keyspace.inFlightKey(), TASK_ID).trim());
    }

    private void assign() throws Exception {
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
                FENCING_TOKEN,
                TASK_ID);
    }

    private String acknowledge(String executor, String leaseId, String token) throws Exception {
        return redis(
                "EVAL",
                RedisGrpcTaskStreamScripts.acknowledgeScript(),
                "3",
                keyspace.ownerKey(),
                keyspace.assignmentKey(),
                keyspace.inFlightKey(),
                executor,
                leaseId,
                token,
                Long.toString(ACKNOWLEDGED_AT),
                TASK_ID);
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        String[] safeArgs = args;
        if (args.length > 1 && "EVAL".equals(args[0]) && args[1].startsWith("--")) {
            safeArgs = args.clone();
            safeArgs[1] = "local _gamelan_cli_script_prefix = true\n" + safeArgs[1];
        }
        String[] command = new String[safeArgs.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(safeArgs, 0, command, 2, safeArgs.length);
        var result = REDIS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout();
    }
}
