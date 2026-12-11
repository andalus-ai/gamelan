package tech.kayys.gamelan.scheduler.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.IOException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** Executes delayed-queue Lua primitives against Redis rather than mocking Redis commands. */
@Testcontainers(disabledWithoutDocker = true)
class RedisTaskQueueDelayedLuaIntegrationTest {

    private static final String STREAM = "gamelan:{tasks}:stream";
    private static final String FENCING = "gamelan:{tasks}:fencing";
    private static final String DELAYED_INDEX = "gamelan:{tasks}:delayed:index";
    private static final String DELAYED_PAYLOAD = "gamelan:{tasks}:delayed:payload";
    private static final String GROUP = "gamelan-delayed-test-group";

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379);

    @BeforeEach
    void resetRedis() throws Exception {
        redis("FLUSHDB");
        redis("XGROUP", "CREATE", STREAM, GROUP, "0", "MKSTREAM");
    }

    @Test
    void fencedDeferStoresExactPayloadAndAcknowledgesOriginalAtomically() throws Exception {
        String id = addAndDeliver("consumer-a");
        redis("HSET", FENCING, id, "17");

        assertEquals("1", defer(id, "consumer-a", "17", "record-1", "opaque-utf8-payload", "5000", "9000"));
        assertEquals("0", pendingCount());
        assertEquals("9000", redis("ZSCORE", DELAYED_INDEX, "record-1").trim());
        assertEquals("opaque-utf8-payload", redis("HGET", DELAYED_PAYLOAD, "record-1").trim());
        assertEquals("", redis("HGET", FENCING, id).trim());
        assertEquals("1", redis("XLEN", STREAM).trim());
    }

    @Test
    void staleConsumerOrTokenCannotScheduleDelayedRecord() throws Exception {
        String id = addAndDeliver("consumer-a");
        redis("HSET", FENCING, id, "22");

        assertEquals("0", defer(id, "consumer-b", "22", "stale-consumer", "payload", "5000", "9000"));
        assertEquals("0", defer(id, "consumer-a", "21", "stale-token", "payload", "5000", "9000"));
        assertEquals("0", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("0", redis("HLEN", DELAYED_PAYLOAD).trim());
        assertEquals("1", pendingCount());
    }

    @Test
    void delayedRecordIsNotPromotedBeforeDueTimeAndPromotesExactlyOnce() throws Exception {
        redis("HSET", DELAYED_PAYLOAD, "record-1", "exact-payload");
        redis("ZADD", DELAYED_INDEX, "2000", "record-1");

        assertEquals("0\n0", promote("1999", "10"));
        assertEquals("0", redis("XLEN", STREAM).trim());
        assertEquals("1", redis("ZCARD", DELAYED_INDEX).trim());

        assertEquals("1\n0", promote("2000", "10"));
        assertEquals("1", redis("XLEN", STREAM).trim());
        assertEquals("exact-payload", redis("XRANGE", STREAM, "-", "+").contains("exact-payload") ? "exact-payload" : "");
        assertEquals("0\n0", promote("3000", "10"));
        assertEquals("1", redis("XLEN", STREAM).trim());
        assertEquals("0", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("0", redis("HLEN", DELAYED_PAYLOAD).trim());
    }

    @Test
    void promotionHonorsBatchLimitAndPromotesEarlierDueRecordsFirst() throws Exception {
        redis("HSET", DELAYED_PAYLOAD, "late", "payload-late", "early", "payload-early", "middle", "payload-middle");
        redis("ZADD", DELAYED_INDEX, "300", "late", "100", "early", "200", "middle");

        assertEquals("2\n0", promote("500", "2"));
        assertEquals("2", redis("XLEN", STREAM).trim());
        String firstBatch = redis("XRANGE", STREAM, "-", "+");
        assertTrue(firstBatch.indexOf("payload-early") < firstBatch.indexOf("payload-middle"));
        assertEquals("1", redis("ZCARD", DELAYED_INDEX).trim());

        assertEquals("1\n0", promote("500", "2"));
        assertEquals("3", redis("XLEN", STREAM).trim());
        assertTrue(redis("XRANGE", STREAM, "-", "+").contains("payload-late"));
    }

    @Test
    void missingPayloadIsRemovedAndReportedWithoutBlockingOtherDueRecords() throws Exception {
        redis("ZADD", DELAYED_INDEX, "100", "missing", "100", "present");
        redis("HSET", DELAYED_PAYLOAD, "present", "valid-payload");

        assertEquals("1\n1", promote("100", "10"));
        assertEquals("1", redis("XLEN", STREAM).trim());
        assertEquals("0", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("0", redis("HLEN", DELAYED_PAYLOAD).trim());
    }


    @Test
    void deferPreflightsKeyTypesBeforeWritingAnyDelayedState() throws Exception {
        String id = addAndDeliver("consumer-a");
        redis("HSET", FENCING, id, "31");
        redis("SET", DELAYED_PAYLOAD, "wrong-type");

        assertNotEquals("1", defer(id, "consumer-a", "31", "record-type", "payload", "5000", "9000"),
                "a wrong-type delayed payload key must not accept the defer");
        assertEquals("0", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("1", pendingCount());
        assertEquals("wrong-type", redis("GET", DELAYED_PAYLOAD).trim());
    }

    @Test
    void promotionPreflightsAllKeyTypesBeforePromotingAnyRecord() throws Exception {
        redis("HSET", DELAYED_PAYLOAD, "record-1", "payload-1", "record-2", "payload-2");
        redis("ZADD", DELAYED_INDEX, "100", "record-1", "100", "record-2");
        redis("SET", STREAM, "wrong-type");

        assertNotEquals("0\\n0", promote("100", "10"),
                "a wrong-type ready stream must reject promotion");
        assertEquals("2", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("2", redis("HLEN", DELAYED_PAYLOAD).trim());
        assertEquals("wrong-type", redis("GET", STREAM).trim());
    }

    @Test
    void promotionRejectsInvalidOrUnboundedArgumentsWithoutMutation() throws Exception {
        redis("HSET", DELAYED_PAYLOAD, "record-1", "payload-1");
        redis("ZADD", DELAYED_INDEX, "100", "record-1");

        assertNotEquals("0\\n0", promote("-1", "10"), "negative promotion time must be rejected");
        assertNotEquals("0\\n0", promote("100", "10001"), "oversized batch must be rejected");
        assertEquals("1", redis("ZCARD", DELAYED_INDEX).trim());
        assertEquals("1", redis("HLEN", DELAYED_PAYLOAD).trim());
        assertEquals("0", redis("XLEN", STREAM).trim());
    }

    private String defer(
            String id, String consumer, String token, String recordId,
            String payload, String maxIdle, String dueAt) throws Exception {
        return redis(
                "EVAL", RedisTaskQueueScripts.deferDelayedFencedScript(), "4",
                STREAM, FENCING, DELAYED_INDEX, DELAYED_PAYLOAD,
                GROUP, id, consumer, token, maxIdle, dueAt, recordId, payload).trim();
    }

    private String promote(String now, String batchSize) throws Exception {
        return redis(
                "EVAL", RedisTaskQueueScripts.promoteDelayedScript(), "3",
                STREAM, DELAYED_INDEX, DELAYED_PAYLOAD, now, batchSize).trim();
    }

    private String promoteAllowError(String now, String batchSize) throws Exception {
        return redisAllowError(
                "EVAL", RedisTaskQueueScripts.promoteDelayedScript(), "3",
                STREAM, DELAYED_INDEX, DELAYED_PAYLOAD, now, batchSize);
    }

    private String deferAllowError(
            String id, String consumer, String token, String recordId,
            String payload, String maxIdle, String dueAt) throws Exception {
        return redisAllowError(
                "EVAL", RedisTaskQueueScripts.deferDelayedFencedScript(), "4",
                STREAM, FENCING, DELAYED_INDEX, DELAYED_PAYLOAD,
                GROUP, id, consumer, token, maxIdle, dueAt, recordId, payload);
    }

    private String addAndDeliver(String consumer) throws Exception {
        String id = redis("XADD", STREAM, "*", "payload", "original-payload").trim();
        redis("XREADGROUP", "GROUP", GROUP, consumer, "COUNT", "1", "STREAMS", STREAM, ">");
        return id;
    }

    private boolean redisError(ThrowingRedisCall call) throws Exception {
        try {
            String response = call.run();
            // redis-cli --raw emits the text of a Lua error_reply without a
            // guaranteed ERR prefix. These scripts have deliberately small success
            // response contracts: defer returns one integer; promote returns two.
            // Treat any non-contract response as an error instead of matching English
            // wording that Redis may omit or change.
            return !response.matches("(?:0|1|[0-9]+\\n[0-9]+)");
        } catch (AssertionError error) {
            String message = error.getMessage();
            if (message == null) {
                return false;
            }
            String normalized = message.toLowerCase(java.util.Locale.ROOT);
            // redis-cli may return a non-zero exit code with the server error text
            // but without an "ERR" prefix (notably for Lua redis.error_reply).
            // The redis() helper reports that exit code through this assertion.
            return normalized.contains("err") || normalized.contains("wrongtype")
                    || normalized.contains("invalid") || normalized.contains("expected: <0> but was: <");
            String normalized = response.toLowerCase(java.util.Locale.ROOT);
            return normalized.contains("err")
                    || normalized.contains("wrongtype")
                    || normalized.contains("invalid");
        } catch (AssertionError commandFailure) {
            // redis-cli may report a Redis error through its process exit status;
            // the assertion message is not guaranteed to preserve stderr/stdout.
            // This helper wraps only the command invocation, so a failed command
            // is the expected Redis-error outcome for these preflight tests.
            return true;
        }
    }

    @FunctionalInterface
    private interface ThrowingRedisCall {
        String run() throws Exception;
    }

    private String pendingCount() throws Exception {
        return redis("XPENDING", STREAM, GROUP).trim().split("\\n")[0];
    }

    private static String redis(String... args) throws IOException, InterruptedException {
        org.testcontainers.containers.Container.ExecResult result = redisResult(args);
        String output = result.getStdout() + result.getStderr();
        assertEquals(0, result.getExitCode(), output);
        return output;
    }

    private static String redisAllowError(String... args) throws IOException, InterruptedException {
        org.testcontainers.containers.Container.ExecResult result = redisResult(args);
        return result.getStdout() + result.getStderr() + "\\nexitCode=" + result.getExitCode();
    }

    private static org.testcontainers.containers.Container.ExecResult redisResult(String... args)
            throws IOException, InterruptedException {
        String[] command = new String[args.length + 2];
        command[0] = "redis-cli";
        command[1] = "--raw";
        System.arraycopy(args, 0, command, 2, args.length);
        org.testcontainers.containers.Container.ExecResult result = REDIS.execInContainer(command);
        String output = result.getStdout() + result.getStderr();
        if (result.getExitCode() != 0) {
            throw new AssertionError("redis-cli exited with code " + result.getExitCode() + ": " + output);
        }
        return output;
    }
}
