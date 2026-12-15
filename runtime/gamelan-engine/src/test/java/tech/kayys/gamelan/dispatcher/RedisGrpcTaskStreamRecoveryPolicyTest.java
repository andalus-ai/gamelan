package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamRecoveryPolicyTest {
    private record Pending(String id) { }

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
        List<Pending> pending = List.of(
                new Pending("old"), new Pending("boundary"),
                new Pending("active"), new Pending("unknown"));
        Map<String, Double> scores = Map.of("old", 99.0, "boundary", 100.0, "active", 101.0);
        assertEquals(List.of(new Pending("old"), new Pending("unknown")),
                RedisGrpcTaskStreamRecoveryPolicy.excludeActiveAckLeases(
                        pending, Pending::id, scores, 100.0));
    }

    @Test void missingLeaseMetadataRemainsRecoverable() {
        List<Pending> pending = List.of(new Pending("known"), new Pending(null), new Pending("missing"));
        assertEquals(pending,
                RedisGrpcTaskStreamRecoveryPolicy.excludeActiveAckLeases(
                        pending, Pending::id, Map.of("known", 50.0), 100.0));
    }

    @Test void distinctTaskIdsPreserveFirstSeenOrder() {
        assertEquals(List.of("a", "b"),
                RedisGrpcTaskStreamRecoveryPolicy.distinctTaskIds(
                        Arrays.asList("a", null, "b", "a")));
    }
}
