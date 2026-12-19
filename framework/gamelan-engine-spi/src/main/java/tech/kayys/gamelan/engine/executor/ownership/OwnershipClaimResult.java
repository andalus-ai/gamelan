package tech.kayys.gamelan.engine.executor.ownership;

import java.util.Objects;
import java.util.Optional;

/**
 * Result of an atomic executor ownership claim.
 */
public record OwnershipClaimResult(Status status, Optional<ExecutorOwnership> ownership) {

    public OwnershipClaimResult {
        Objects.requireNonNull(status, "status cannot be null");
        ownership = ownership != null ? ownership : Optional.empty();
        if ((status == Status.CLAIMED || status == Status.ALREADY_OWNED) && ownership.isEmpty()) {
            throw new IllegalArgumentException(status + " requires the resulting ownership");
        }
        if (status == Status.OWNED_BY_ANOTHER && ownership.isPresent()) {
            throw new IllegalArgumentException("Conflicting ownership must not expose the existing owner");
        }
    }

    public static OwnershipClaimResult claimed(ExecutorOwnership ownership) {
        return new OwnershipClaimResult(Status.CLAIMED, Optional.of(Objects.requireNonNull(ownership)));
    }

    public static OwnershipClaimResult alreadyOwned(ExecutorOwnership ownership) {
        return new OwnershipClaimResult(Status.ALREADY_OWNED, Optional.of(Objects.requireNonNull(ownership)));
    }

    public static OwnershipClaimResult ownedByAnother() {
        return new OwnershipClaimResult(Status.OWNED_BY_ANOTHER, Optional.empty());
    }

    public enum Status {
        CLAIMED,
        ALREADY_OWNED,
        OWNED_BY_ANOTHER
    }
}
