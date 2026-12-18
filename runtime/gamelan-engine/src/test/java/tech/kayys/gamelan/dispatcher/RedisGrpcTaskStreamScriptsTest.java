package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamScriptsTest {

    private static final String TASK_ID = "run-1:node-1:1";

    @Test
    void assignmentCommandUsesOnlyKeysFromTheSamePartitionAndPersistsExactContext() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask(TASK_ID, "executor/a", 64);
        DispatchContext context = new DispatchContext("lease-42", Long.MAX_VALUE);

        var command = RedisGrpcTaskStreamScripts.assignCommand(
                keyspace, "payload-one", "executor/a", context, TASK_ID);

        assertEquals("4", command.get(1));
        assertEquals(keyspace.streamKey(), command.get(2));
        assertEquals(keyspace.ownerKey(), command.get(3));
        assertEquals(keyspace.messageKey(), command.get(4));
        assertEquals(keyspace.assignmentKey(), command.get(5));
        assertEquals("payload-one", command.get(6));
        assertEquals("executor/a", command.get(7));
        assertEquals("lease-42", command.get(8));
        assertEquals(Long.toString(Long.MAX_VALUE), command.get(9));
        assertEquals(TASK_ID, command.get(10));
        for (int i = 2; i <= 5; i++) {
            assertTrue(command.get(i).contains("{" + keyspace.hashTag() + "}"));
        }
    }

    @Test
    void verifyAndCompletionCommandsUseOnlySamePartitionKeys() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask(TASK_ID, "executor/a", 64);
        DispatchContext context = new DispatchContext("lease-42", Long.MAX_VALUE);

        var verify = RedisGrpcTaskStreamScripts.verifyCommand(keyspace, "executor/a", context);
        assertEquals("2", verify.get(1));
        assertEquals(keyspace.ownerKey(), verify.get(2));
        assertEquals(keyspace.assignmentKey(), verify.get(3));
        assertEquals("lease-42", verify.get(5));
        assertEquals(Long.toString(Long.MAX_VALUE), verify.get(6));

        var recovery = RedisGrpcTaskStreamScripts.recoveryVerifyCommand(
                keyspace, "executor/a", context, TASK_ID, "1740000000000-0");
        assertEquals("3", recovery.get(1));
        assertEquals(keyspace.ownerKey(), recovery.get(2));
        assertEquals(keyspace.messageKey(), recovery.get(3));
        assertEquals(keyspace.assignmentKey(), recovery.get(4));
        assertEquals(TASK_ID, recovery.get(8));
        assertEquals("1740000000000-0", recovery.get(9));
        for (int i = 2; i <= 4; i++) {
            assertTrue(recovery.get(i).contains("{" + keyspace.hashTag() + "}"));
        }

        var complete = RedisGrpcTaskStreamScripts.completeCommand(
                keyspace, "gamelan-grpc-stream", "executor/a", context, TASK_ID);
        assertEquals("5", complete.get(1));
        assertEquals(keyspace.streamKey(), complete.get(2));
        assertEquals(keyspace.ownerKey(), complete.get(3));
        assertEquals(keyspace.messageKey(), complete.get(4));
        assertEquals(keyspace.assignmentKey(), complete.get(5));
        assertEquals(keyspace.inFlightKey(), complete.get(6));
        for (int i = 2; i <= 6; i++) {
            assertTrue(complete.get(i).contains("{" + keyspace.hashTag() + "}"));
        }
    }

    @Test
    void commandBuildersRejectInvalidArguments() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask(TASK_ID, "executor-a", 64);

        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.assignCommand(keyspace, "", "executor-a",
                        DispatchContext.unfenced(), TASK_ID));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.assignCommand(keyspace, "payload", " ",
                        DispatchContext.unfenced(), TASK_ID));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.assignCommand(keyspace, "payload", "executor-a",
                        new DispatchContext("", 1L), TASK_ID));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.verifyCommand(keyspace, " ", DispatchContext.unfenced()));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.recoveryVerifyCommand(keyspace, "executor-a",
                        DispatchContext.unfenced(), TASK_ID, " "));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.completeCommand(keyspace, " ", "executor-a",
                        DispatchContext.unfenced(), TASK_ID));
        assertThrows(NullPointerException.class, () ->
                RedisGrpcTaskStreamScripts.assignCommand(null, "payload", "executor-a",
                        DispatchContext.unfenced(), TASK_ID));
    }
}