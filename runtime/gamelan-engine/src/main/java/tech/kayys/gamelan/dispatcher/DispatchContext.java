package tech.kayys.gamelan.dispatcher;

import java.util.Objects;

/**
 * Queue ownership metadata associated with one dispatch attempt.
 *
 * <p>The token is monotonic for a queue entry and must be checked by an executor
 * at the point where externally visible side effects are committed. Transporting
 * this value does not itself provide fencing for arbitrary external systems.</p>
 *
 * @param leaseId stable identifier for the queue lease
 * @param fencingToken monotonically increasing ownership token; zero means unfenced
 */
public record DispatchContext(String leaseId, long fencingToken) {

    public DispatchContext {
        if (fencingToken < 0) {
            throw new IllegalArgumentException("fencingToken cannot be negative");
        }
        leaseId = leaseId == null ? "" : leaseId.trim();
    }

    public static DispatchContext unfenced() {
        return new DispatchContext("", 0L);
    }

    public boolean fenced() {
        return fencingToken > 0;
    }
}