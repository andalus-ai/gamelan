package tech.kayys.gamelan.dispatcher;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/** Pure policy for bounded pending-entry recovery and active ACK lease protection. */
final class RedisGrpcTaskStreamRecoveryPolicy {
    private RedisGrpcTaskStreamRecoveryPolicy() { }

    static int batchSize(int availableCapacity, int configuredMaximum) {
        if (availableCapacity <= 0) return 0;
        return Math.min(availableCapacity, Math.max(1, configuredMaximum));
    }

    static Map<String, Double> scoreMap(List<String> taskIds, List<Double> scores) {
        Objects.requireNonNull(taskIds, "taskIds cannot be null");
        Map<String, Double> result = new HashMap<>();
        for (int index = 0; index < taskIds.size(); index++) {
            Double score = scores != null && index < scores.size() ? scores.get(index) : null;
            if (score != null) result.put(taskIds.get(index), score);
        }
        return Map.copyOf(result);
    }

    static <T> List<T> excludeActiveAckLeases(
            List<T> entries, Function<T, String> taskId,
            Map<String, Double> leaseScores, double activeAfterEpochMillis) {
        Objects.requireNonNull(entries, "entries cannot be null");
        Objects.requireNonNull(taskId, "taskId extractor cannot be null");
        Map<String, Double> scores = leaseScores != null ? leaseScores : Map.of();
        List<T> eligible = new ArrayList<>(entries.size());
        for (T entry : entries) {
            String id = taskId.apply(entry);
            Double score = id == null ? null : scores.get(id);
            if (score == null || score < activeAfterEpochMillis) eligible.add(entry);
        }
        return List.copyOf(eligible);
    }

    static List<String> distinctTaskIds(List<String> taskIds) {
        Objects.requireNonNull(taskIds, "taskIds cannot be null");
        return taskIds.stream().filter(Objects::nonNull).distinct().toList();
    }
}
