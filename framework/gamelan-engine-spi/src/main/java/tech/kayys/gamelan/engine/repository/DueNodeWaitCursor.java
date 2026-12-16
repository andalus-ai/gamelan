package tech.kayys.gamelan.engine.repository;

/** Keyset cursor for tenant-scoped due-node-wait scans. */
public record DueNodeWaitCursor(String afterRunId) {
    public static DueNodeWaitCursor start() { return new DueNodeWaitCursor(null); }
    public boolean hasAfterRunId() { return afterRunId != null && !afterRunId.isBlank(); }
}
