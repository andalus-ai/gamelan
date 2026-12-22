-- Separate the committed event watermark from the materialized snapshot revision.
--
-- workflow_runs.version remains the optimistic-lock revision managed by Hibernate
-- Reactive and the snapshot-update trigger. event_sequence records the highest
-- committed workflow_events.sequence_number represented by the snapshot.
ALTER TABLE workflow_runs
    ADD COLUMN IF NOT EXISTS event_sequence BIGINT NOT NULL DEFAULT 0;

-- Existing event history allocates sequence_number as MAX(sequence_number) + 1,
-- starting at 1. Backfill from the durable event log rather than copying version:
-- older snapshots may have been updated without committing an event batch.
UPDATE workflow_runs AS run
SET event_sequence = COALESCE((
    SELECT MAX(event.sequence_number)
    FROM workflow_events AS event
    WHERE event.tenant_id = run.tenant_id
      AND event.run_id = run.run_id
), 0);

ALTER TABLE workflow_runs
    ADD CONSTRAINT ck_workflow_runs_event_sequence_non_negative
    CHECK (event_sequence >= 0);

COMMENT ON COLUMN workflow_runs.version IS
    'Optimistic persistence revision of the materialized workflow-run snapshot';
COMMENT ON COLUMN workflow_runs.event_sequence IS
    'Highest committed workflow event sequence represented by the workflow-run snapshot';
