package tech.kayys.gamelan.engine.execution;

/**
 * Immutable queue-ownership metadata attached to one task delivery attempt.
 *
 * <p>The fencing token is monotonic for a queue entry. Carrying it to an
 * executor does not itself fence external side effects; the executor or
 * downstream resource must validate ownership at the point of commit.</p>
 *
 * @param leaseId stable identifier for the queue lease
 * @param fencingToken monotonically increasing ownership token; zero means unfenced
 */
public record TaskDispatchContext(String leaseId, long fencingToken) {

    public TaskDispatchContext {
        if (fencingToken < 0) {
            throw new IllegalArgumentException("fencingToken cannot be negative");
        }
        leaseId = leaseId == null ? "" : leaseId.trim();
    }

    public static TaskDispatchContext unfenced() {
        return new TaskDispatchContext("", 0L);
    }

    public boolean fenced() {
        return fencingToken > 0;
    }
}
