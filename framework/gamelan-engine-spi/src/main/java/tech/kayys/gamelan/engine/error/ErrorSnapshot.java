package tech.kayys.gamelan.engine.error;

import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import tech.kayys.gamelan.engine.payload.ExecutionPayloads;

public class ErrorSnapshot {
    private final String code;
    private final String message;
    private final String stackTrace;
    private final Map<String, Object> context;

    @JsonCreator
    public ErrorSnapshot(
            @JsonProperty("code") String code,
            @JsonProperty("message") String message,
            @JsonProperty("stackTrace") String stackTrace,
            @JsonProperty("context") Map<String, Object> context) {
        this.code = code;
        this.message = message;
        this.stackTrace = stackTrace;
        this.context = ExecutionPayloads.immutableMap(context);
    }

    /** Backward-compatible constructor for snapshots written before error context was persisted. */
    public ErrorSnapshot(String code, String message, String stackTrace) {
        this(code, message, stackTrace, Map.of());
    }

    @JsonProperty("code")
    public String code() {
        return code;
    }

    @JsonProperty("message")
    public String message() {
        return message;
    }

    @JsonProperty("stackTrace")
    public String stackTrace() {
        return stackTrace;
    }

    @JsonProperty("context")
    public Map<String, Object> context() {
        return context;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ErrorSnapshot that = (ErrorSnapshot) o;
        return Objects.equals(code, that.code)
                && Objects.equals(message, that.message)
                && Objects.equals(stackTrace, that.stackTrace)
                && Objects.equals(context, that.context);
    }

    @Override
    public int hashCode() {
        return Objects.hash(code, message, stackTrace, context);
    }

    @Override
    public String toString() {
        return "ErrorSnapshot{" +
                "code='" + code + '\'' +
                ", message='" + message + '\'' +
                ", stackTrace='" + stackTrace + '\'' +
                ", context=" + context +
                '}';
    }
}
