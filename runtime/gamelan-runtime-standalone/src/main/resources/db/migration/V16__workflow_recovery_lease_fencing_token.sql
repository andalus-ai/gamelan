-- Add a monotonic generation to recovery leases.
-- Existing leases start at generation zero; the next successful acquire/renew
-- advances the token. Old application versions must not run concurrently with
-- this migration because they cannot compare the generation during release.
ALTER TABLE workflow_recovery_leases
    ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;

ALTER TABLE workflow_recovery_leases
    ADD CONSTRAINT ck_workflow_recovery_leases_fencing_token_non_negative
    CHECK (fencing_token >= 0);

COMMENT ON COLUMN workflow_recovery_leases.fencing_token
    IS 'Monotonic lease generation used for compare-and-set renewal and release';
