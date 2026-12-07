package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Executes the production Lua resources against Redis itself. Unit tests that only inspect
 * script text cannot catch Redis command syntax or PEL behavior regressions.
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisTaskQueueLuaIntegrationTest {

    private static final String STREAM = "gamelan:test:tasks";
    private static final String GROUP = "gamelan-test-group";
    private static final String FENCING = "gamelan:test:fencing";

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
            .withExposedPorts(6379);

    @BeforeEach
    void resetRedis() throws Exception {
        redis("FLUSHDB");
        redis("XGROUP", "CREATE", STREAM, GROUP, "0", "MKSTREAM");
    }

    @Test
    void renewalSucceedsOnlyForCurrentConsumerAndWithinIdleThreshold() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        assertEquals("1", renew(id, "consumer-a", 1, 5_000));
        assertEquals("0", renew(id, "consumer-a", 2, 5_000));
        assertEquals("0", renew(id, "consumer-b", 1, 5_000));

        Thread.sleep(75);
        assertEquals("0", renew(id, "consumer-a", 1, 1));
    }

    @Test
    void renewalRejectsPreviousConsumerAfterAnotherConsumerReclaimsEntry() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");
        assertEquals("2", allocateToken(id, "consumer-b"));

        assertEquals("0", renew(id, "consumer-a", 1, 5_000));
        assertEquals("0", renew(id, "consumer-b", 1, 5_000));
        assertEquals("1", renew(id, "consumer-b", 2, 5_000));
    }

    @Test
    void renewalRejectsMissingPendingEntry() throws Exception {
        assertEquals("0", renew("9999999999999-0", "consumer-a", 1, 5_000));
    }

    @Test
    void fencingTokenIsAllocatedOnlyToCurrentPendingOwner() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        assertEquals("0", allocateToken(id, "consumer-b"));
        assertEquals("1", redis("HGET", FENCING, id).trim());
    }

    @Test
    void fencingTokenIncreasesWhenPendingEntryIsReclaimed() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");

        assertEquals("0", allocateToken(id, "consumer-a"));
        assertEquals("2", allocateToken(id, "consumer-b"));
        assertEquals("2", redis("HGET", FENCING, id).trim());
    }

    @Test
    void repeatedAllocationInvalidatesEarlierTokenForSameEntry() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        assertEquals("2", allocateToken(id, "consumer-a"));
        assertEquals("2", redis("HGET", FENCING, id).trim());
    }


    @Test
    void fencedAcknowledgementRequiresCurrentOwnerAndExactToken() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));

        assertEquals("0", acknowledgeFenced(id, "consumer-b", 1));
        assertEquals("0", acknowledgeFenced(id, "consumer-a", 2));
        assertEquals("1", acknowledgeFenced(id, "consumer-a", 1));
        assertEquals("", redis("HGET", FENCING, id).trim());
        assertEquals("0", acknowledgeFenced(id, "consumer-a", 1));
    }

    @Test
    void staleFencedOwnerCannotAcknowledgeAfterReclaim() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");
        assertEquals("2", allocateToken(id, "consumer-b"));

        assertEquals("0", acknowledgeFenced(id, "consumer-a", 1));
        assertEquals("1", acknowledgeFenced(id, "consumer-b", 2));
    }

    @Test
    void fencedRenewalRequiresCurrentOwnerAndExactToken() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));

        assertEquals("0", renewFenced(id, "consumer-b", 1, 5_000));
        assertEquals("0", renewFenced(id, "consumer-a", 2, 5_000));
        assertEquals("1", renewFenced(id, "consumer-a", 1, 5_000));
    }

    @Test
    void staleFencedOwnerCannotRenewAfterReclaim() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");
        assertEquals("2", allocateToken(id, "consumer-b"));

        assertEquals("0", renewFenced(id, "consumer-a", 1, 5_000));
        assertEquals("1", renewFenced(id, "consumer-b", 2, 5_000));
    }

    @Test
    void fencedRenewalRejectsExpiredIdleThreshold() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));
        Thread.sleep(75);
        assertEquals("0", renewFenced(id, "consumer-a", 1, 1));
    }

    @Test
    void fencedCommandsRejectUnfencedTokens() {
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.acknowledgeFencedCommand("message-1", "consumer-a", 0));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> RedisTaskQueueScripts.renewFencedCommand(
                        "message-1", "consumer-a", -1, java.time.Duration.ofSeconds(1)));
    }

    private String acknowledgeFenced(String id, String consumer, long token) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.acknowledgeFencedScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer,
                Long.toString(token)).trim();
    }

    private String renewFenced(String id, String consumer, long token, long maxIdleMillis) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.renewFencedScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer,
                Long.toString(token),
                Long.toString(maxIdleMillis)).trim();
    }

    private String addAndDeliver(String consumer) throws Exception {
        String id = redis("XADD", STREAM, "*", "payload", "opaque-task-payload").trim();
        redis("XREADGROUP", "GROUP", GROUP, consumer, "COUNT", "1", "STREAMS", STREAM, ">");
        return id;
    }

    private String renew(String id, String consumer, long token, long maxIdleMillis) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.renewLeaseScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer,
                Long.toString(token),
                Long.toString(maxIdleMillis)).trim();
    }

    @Test
    void legacyAcknowledgementCannotBypassAnAllocatedFencingToken() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        assertEquals("0", acknowledgeUnfenced(id));
        assertEquals("1", acknowledgeFenced(id, "consumer-a", 1));
    }

    @Test
    void legacyAcknowledgementRemainsAvailableForUnfencedEntries() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", acknowledgeUnfenced(id));
        assertEquals("0", redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0]);
    }

    @Test
    void fencedAcknowledgementRequiresTheCurrentToken() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        assertEquals("0", acknowledgeFenced(id, "consumer-a", 2));
        assertEquals("1", acknowledgeFenced(id, "consumer-a", 1));
        assertEquals("0", redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0]);
        assertEquals("", redis("HGET", FENCING, id).trim());
    }

    @Test
    void staleConsumerCannotAcknowledgeAfterOwnershipTransfers() throws Exception {
        String id = addAndDeliver("consumer-a");

        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");
        assertEquals("2", allocateToken(id, "consumer-b"));

        assertEquals("0", acknowledgeFenced(id, "consumer-a", 1));
        assertEquals("1", acknowledgeFenced(id, "consumer-b", 2));
        assertEquals("0", redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0]);
    }

    @Test
    void fencedDeferAtomicallyRequeuesAndAcknowledgesCurrentDelivery() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));

        assertEquals("1", defer(id, "consumer-a", 1, "{\"task\":\"replacement\"}"));
        assertEquals("0", redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0]);
        assertEquals("2", redis("XLEN", STREAM).trim());
        assertEquals("", redis("HGET", FENCING, id).trim());
    }

    @Test
    void staleFencedDeferDoesNotCreateReplacementOrAcknowledge() throws Exception {
        String id = addAndDeliver("consumer-a");
        assertEquals("1", allocateToken(id, "consumer-a"));
        redis("XAUTOCLAIM", STREAM, GROUP, "consumer-b", "0", "0-0", "COUNT", "1");
        assertEquals("2", allocateToken(id, "consumer-b"));

        assertEquals("0", defer(id, "consumer-a", 1, "{\"task\":\"stale\"}"));
        assertEquals("1", redis("XLEN", STREAM).trim());
        assertEquals("1", redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0]);
        assertEquals("2", redis("HGET", FENCING, id).trim());
    }

    private String defer(String id, String consumer, long token, String payload) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.deferFencedScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer,
                Long.toString(token),
                "5000",
                payload).trim();
    }

    private String acknowledgeUnfenced(String id) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.acknowledgeUnfencedScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id).trim();
    }

    private String acknowledgeFenced(String id, String consumer, long token) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.acknowledgeFencedScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer,
                Long.toString(token)).trim();
    }

    private String allocateToken(String id, String consumer) throws Exception {
        return redis(
                "EVAL",
                RedisTaskQueueScripts.allocateFencingTokenScript(),
                "2",
                STREAM,
                FENCING,
                GROUP,
                id,
                consumer).trim();
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        String[] command = new String[args.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        org.testcontainers.containers.Container.ExecResult result = REDIS.execInContainer(command);
        assertEquals(0, result.getExitCode(), result.getStderr());
        return result.getStdout();
    }
}
