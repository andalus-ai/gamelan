-- Durable idempotency ledger for node-failure transitions.
-- This is intentionally distinct from workflow_processed_node_results (delivery markers)
-- and workflow_run_wakeup_outbox (coalesced delivery intents).
CREATE TABLE IF NOT EXISTS workflow_node_failure_operations (
    tenant_id VARCHAR(64) NOT NULL,
    run_id VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(256) NOT NULL,
    node_id VARCHAR(128) NOT NULL,
    attempt INTEGER NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    outcome_status VARCHAR(16) NOT NULL,
    outcome JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_workflow_node_failure_operations
        PRIMARY KEY (tenant_id, run_id, idempotency_key),
    CONSTRAINT ck_workflow_node_failure_operation_key_nonblank
        CHECK (length(btrim(idempotency_key)) > 0),
    CONSTRAINT ck_workflow_node_failure_operation_attempt_nonnegative
        CHECK (attempt >= 0),
    CONSTRAINT ck_workflow_node_failure_operation_fingerprint_sha256
        CHECK (request_fingerprint ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_workflow_node_failure_operation_outcome_status
        CHECK (outcome_status IN ('APPLIED', 'STALE')),
    CONSTRAINT ck_workflow_node_failure_operation_outcome_object
        CHECK (jsonb_typeof(outcome) = 'object')
);

CREATE INDEX IF NOT EXISTS idx_workflow_node_failure_operations_run
    ON workflow_node_failure_operations(tenant_id, run_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_workflow_node_failure_operations_target
    ON workflow_node_failure_operations(tenant_id, run_id, node_id, attempt);

COMMENT ON TABLE workflow_node_failure_operations
    IS 'Immutable idempotency outcomes for tenant-scoped node-failure transitions; written atomically with the run snapshot, execution events, and wake-up intent';
COMMENT ON COLUMN workflow_node_failure_operations.idempotency_key
    IS 'Caller-provided operation identity, unique within a tenant and workflow run';
COMMENT ON COLUMN workflow_node_failure_operations.request_fingerprint
    IS 'Lowercase SHA-256 hex digest of the canonical failure request; key reuse with a different fingerprint is a conflict';
COMMENT ON COLUMN workflow_node_failure_operations.outcome
    IS 'Serialized terminal operation outcome returned for exact duplicate requests';
