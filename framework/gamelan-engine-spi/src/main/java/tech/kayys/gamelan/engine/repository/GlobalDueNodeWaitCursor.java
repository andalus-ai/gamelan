package tech.kayys.gamelan.engine.repository;

/** Keyset position for global due-wait scans ordered by tenant ID and run ID. */
public record GlobalDueNodeWaitCursor(String afterTenantId, String afterRunId) {
    public static GlobalDueNodeWaitCursor start() {
        return new GlobalDueNodeWaitCursor(null, null);
    }

    public boolean hasPosition() {
        return afterTenantId != null && !afterTenantId.isBlank()
                && afterRunId != null && !afterRunId.isBlank();
    }
}
