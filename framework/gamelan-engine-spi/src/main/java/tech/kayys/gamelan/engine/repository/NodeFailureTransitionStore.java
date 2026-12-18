package tech.kayys.gamelan.engine.repository;

import io.smallrye.mutiny.Uni;

/**
 * Persistence port for an atomic, idempotent node-failure transition.
 *
 * <p>Implementations must provide one durable transaction boundary for the
 * operation identity/outcome, authoritative workflow-run mutation, resulting
 * execution events, and retry/wakeup outbox intent. Implementations that
 * cannot provide this guarantee must fail closed; a process-local deduplication
 * map is not a conforming implementation.</p>
 *
 * <p>The port is deliberately separate from {@link WorkflowRunRepository}:
 * existing repository methods own their transaction scopes and cannot be
 * assumed to participate in a caller-owned transaction.</p>
 */
public interface NodeFailureTransitionStore {

    /**
     * Applies the transition exactly once for a tenant/run/idempotency-key
     * identity, returning {@code DUPLICATE} for an identical prior operation
     * and {@code STALE} when the expected node attempt is no longer current.
     *
     * <p>Reusing an idempotency key with a different operation fingerprint
     * must fail deterministically.</p>
     */
    Uni<NodeFailureTransitionOutcome> apply(NodeFailureTransition transition);
}
