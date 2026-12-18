package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamAckScriptsTest {

    @Test
    void acknowledgementCommandUsesSamePartitionKeysAndExactFencingToken() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor/a", 64);
        DispatchContext context = new DispatchContext("lease-42", Long.MAX_VALUE);

        var command = RedisGrpcTaskStreamScripts.acknowledgeCommand(
                keyspace, "executor/a", context, 1_700_000_000_000L, "run-1:node-1:1");

        assertEquals("3", command.get(1));
        assertEquals(keyspace.ownerKey(), command.get(2));
        assertEquals(keyspace.assignmentKey(), command.get(3));
        assertEquals(keyspace.inFlightKey(), command.get(4));
        assertEquals("executor/a", command.get(5));
        assertEquals("lease-42", command.get(6));
        assertEquals(Long.toString(Long.MAX_VALUE), command.get(7));
        assertEquals("1700000000000", command.get(8));
        assertEquals("run-1:node-1:1", command.get(9));
        for (int i = 2; i <= 4; i++) {
            assertTrue(command.get(i).contains("{" + keyspace.hashTag() + "}"));
        }
    }

    @Test
    void acknowledgementCommandRejectsInvalidArguments() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("task", "executor", 64);

        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.acknowledgeCommand(
                        keyspace, " ", DispatchContext.unfenced(), 1L, "task"));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.acknowledgeCommand(
                        keyspace, "executor", DispatchContext.unfenced(), -1L, "task"));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.acknowledgeCommand(
                        keyspace, "executor", DispatchContext.unfenced(), 1L, " "));
        assertThrows(IllegalArgumentException.class, () ->
                RedisGrpcTaskStreamScripts.acknowledgeCommand(
                        keyspace, "executor", new DispatchContext("", 1L), 1L, "task"));
    }
}
