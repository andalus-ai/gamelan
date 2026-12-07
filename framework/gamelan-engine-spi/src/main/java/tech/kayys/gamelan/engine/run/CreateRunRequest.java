package tech.kayys.gamelan.engine.run;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.util.Map;
import jakarta.validation.constraints.NotNull;
import tech.kayys.gamelan.engine.payload.ExecutionPayloads;

public class CreateRunRequest {
    @NotNull
    private String workflowId;

    @NotNull
    private String workflowVersion;

    private Map<String, Object> inputs = Map.of();
    private String correlationId;
    private Map<String, String> labels = Map.of();
    private boolean autoStart = true;

    // Server-resolved identity; excluded from JSON so callers cannot supply it.
    private String actorId;

    // Resolved at the API boundary (REST/gRPC layer) — not set by callers directly
    private tech.kayys.gamelan.engine.tenant.TenantId tenantId;

    public CreateRunRequest() {
    }

    public CreateRunRequest(String workflowId, String workflowVersion, Map<String, Object> inputs,
            String correlationId, boolean autoStart) {
        this.workflowId = workflowId;
        this.workflowVersion = workflowVersion;
        setInputs(inputs);
        this.correlationId = correlationId;
        this.autoStart = autoStart;
    }

    public tech.kayys.gamelan.engine.tenant.TenantId getTenantId() {
        return tenantId;
    }

    public void setTenantId(tech.kayys.gamelan.engine.tenant.TenantId tenantId) {
        this.tenantId = tenantId;
    }

    @JsonIgnore
    public String getActorId() { return actorId; }

    @JsonIgnore
    public void setActorId(String actorId) {
        this.actorId = actorId == null || actorId.isBlank() ? null : actorId.trim();
    }

    public String getWorkflowId() {
        return workflowId;
    }

    public void setWorkflowId(String workflowId) {
        this.workflowId = workflowId;
    }

    public String getWorkflowVersion() {
        return workflowVersion;
    }

    public void setWorkflowVersion(String workflowVersion) {
        this.workflowVersion = workflowVersion;
    }

    public Map<String, Object> getInputs() {
        return inputs;
    }

    public void setInputs(Map<String, Object> inputs) {
        this.inputs = ExecutionPayloads.immutableMap(inputs);
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
    }

    public Map<String, String> getLabels() {
        return labels;
    }

    public void setLabels(Map<String, String> labels) {
        this.labels = labels == null ? Map.of() : Map.copyOf(labels);
    }

    public boolean isAutoStart() {
        return autoStart;
    }

    public void setAutoStart(boolean autoStart) {
        this.autoStart = autoStart;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private Map<String, String> labels;
        private String workflowId;
        private String workflowVersion;
        private Map<String, Object> inputs;
        private String correlationId;
        private boolean autoStart = true;
        private tech.kayys.gamelan.engine.tenant.TenantId tenantId;

        public Builder workflowId(String workflowId) {
            this.workflowId = workflowId;
            return this;
        }

        public Builder workflowVersion(String workflowVersion) {
            this.workflowVersion = workflowVersion;
            return this;
        }

        public Builder inputs(Map<String, Object> inputs) {
            this.inputs = ExecutionPayloads.immutableMap(inputs);
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder labels(Map<String, String> labels) {
            this.labels = labels;
            return this;
        }

        public Builder autoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        public Builder tenantId(tech.kayys.gamelan.engine.tenant.TenantId tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        public CreateRunRequest build() {
            CreateRunRequest r = new CreateRunRequest(workflowId, workflowVersion, inputs, correlationId, autoStart);
            r.setTenantId(tenantId);
            r.setLabels(labels);
            return r;
        }
    }

    @Override
    public String toString() {
        return "CreateRunRequest{" +
                "workflowId='" + workflowId + '\'' +
                ", workflowVersion='" + workflowVersion + '\'' +
                ", inputs=" + inputs +
                ", correlationId='" + correlationId + '\'' +
                ", labels=" + labels +
                ", autoStart=" + autoStart +
                '}';
    }
}
