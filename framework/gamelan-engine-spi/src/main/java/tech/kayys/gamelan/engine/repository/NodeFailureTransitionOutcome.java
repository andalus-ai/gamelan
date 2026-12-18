package tech.kayys.gamelan.engine.repository;

/**
 * Durable outcome of an idempotent node-failure transition.
 *
 * <p>{@link #DUPLICATE} means the same operation identity and fingerprint
 * were previously accepted. A key reused with a different fingerprint is a
 * conflict and must be reported as a failure, never as a duplicate.</p>
 */
public enum NodeFailureTransitionOutcome {
    APPLIED,
    DUPLICATE,
    STALE
}
