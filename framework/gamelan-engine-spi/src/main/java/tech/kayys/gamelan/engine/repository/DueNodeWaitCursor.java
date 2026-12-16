package tech.kayys.gamelan.engine.repository;

/**
 * Keyset cursor for due-node-wait scans. A null tenant/run pair represents the
 * beginning of a global scan; tenant-scoped scans use only afterRunId.
 */
public record DueNodeWaitCursor(String afterTenantId, String afterRunId) {
    public DueNodeWaitCursor(String afterRunId) {
        this(null, afterRunId);
    }

    public static DueNodeWaitCursor start() {
        return new DueNodeWaitCursor(null, null);
    }

    public boolean hasAfterRunId() {
        return afterRunId != null && !afterRunId.isBlank();
    }

    public boolean hasAfterTenantId() {
        return afterTenantId != null && !afterTenantId.isBlank();
    }

    public boolean hasGlobalPosition() {
        return hasAfterTenantId() && hasAfterRunId();
    }
}
