package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamRecoveryPolicyTest {
    @Test void boundsRecoveryBatchByCapacityAndConfiguredMaximum() {
        assertEquals(0, RedisGrpcTaskStreamRecoveryPolicy.batchSize(0, 100));
        assertEquals(0, RedisGrpcTaskStreamRecoveryPolicy.batchSize(-1, 100));
        assertEquals(3, RedisGrpcTaskStreamRecoveryPolicy.batchSize(3, 100));
        assertEquals(5, RedisGrpcTaskStreamRecoveryPolicy.batchSize(10, 5));
        assertEquals(1, RedisGrpcTaskStreamRecoveryPolicy.batchSize(10, 0));
    }

    @Test void scoreMapPairsOnlyAvailableScores() {
        assertEquals(Map.of("a", 10.0, "c", 30.0),
                RedisGrpcTaskStreamRecoveryPolicy.scoreMap(
                        List.of("a", "b", "c"), Arrays.asList(10.0, null, 30.0)));
    }

    @Test void activeAckLeaseSuppressesReclaimAtAndAfterCutoff() {
        List<String> pending = List.of("old", "boundary", "active", "unknown");
        Map<String, Double> scores = Map.of("old", 99.0, "boundary", 100.0, "active", 101.0);
        assertEquals(List.of("old", "unknown"),
                RedisGrpcTaskStreamRecoveryPolicy.excludeActiveAckLeases(
                        pending, value -> value, scores, 100.0));
    }

    @Test void missingLeaseMetadataRemainsRecoverable() {
        List<String> pending = Arrays.asList("known", null, "missing");
        assertEquals(pending,
                RedisGrpcTaskStreamRecoveryPolicy.excludeActiveAckLeases(
                        pending, value -> value, Map.of("known", 50.0), 100.0));
    }

    @Test void distinctTaskIdsPreserveFirstSeenOrder() {
        assertEquals(List.of("a", "b"),
                RedisGrpcTaskStreamRecoveryPolicy.distinctTaskIds(
                        Arrays.asList("a", null, "b", "a")));
    }
}
