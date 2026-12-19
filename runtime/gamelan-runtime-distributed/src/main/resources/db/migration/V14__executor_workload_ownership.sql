-- Durable, non-transferable executor workload ownership.
-- A revoked row intentionally remains reserved; executor IDs are never recycled.
CREATE TABLE IF NOT EXISTS executor_ownerships (
    executor_id VARCHAR(255) PRIMARY KEY,
    issuer VARCHAR(512) NOT NULL,
    subject VARCHAR(512) NOT NULL,
    tenant_id VARCHAR(128) NOT NULL,
    release_id VARCHAR(255) NOT NULL,
    workload_id VARCHAR(255) NOT NULL,
    executor_type VARCHAR(255) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',
    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT ck_executor_ownership_status CHECK (status IN ('ACTIVE', 'REVOKED')),
    CONSTRAINT ck_executor_ownership_version CHECK (version >= 0),
    CONSTRAINT ck_executor_ownership_executor_id CHECK (length(btrim(executor_id)) > 0)
);

CREATE INDEX IF NOT EXISTS idx_executor_ownership_workload
    ON executor_ownerships (tenant_id, release_id, workload_id);

CREATE INDEX IF NOT EXISTS idx_executor_ownership_status
    ON executor_ownerships (status, updated_at DESC);

-- Append-only security audit. No JWTs, credentials, endpoints, or mutable metadata are stored.
CREATE TABLE IF NOT EXISTS executor_ownership_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    executor_id VARCHAR(255) NOT NULL,
    event_type VARCHAR(16) NOT NULL,
    issuer VARCHAR(512) NOT NULL,
    subject VARCHAR(512) NOT NULL,
    tenant_id VARCHAR(128) NOT NULL,
    release_id VARCHAR(255) NOT NULL,
    workload_id VARCHAR(255) NOT NULL,
    executor_type VARCHAR(255) NOT NULL,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_executor_ownership_event_type CHECK (event_type IN ('CLAIMED', 'REVOKED'))
);

CREATE INDEX IF NOT EXISTS idx_executor_ownership_events_executor
    ON executor_ownership_events (executor_id, occurred_at DESC);

COMMENT ON TABLE executor_ownerships IS
    'Authoritative immutable executor-ID to workload ownership binding; revoked IDs remain reserved';
COMMENT ON TABLE executor_ownership_events IS
    'Append-only audit of successful executor ownership claims and revocations';
