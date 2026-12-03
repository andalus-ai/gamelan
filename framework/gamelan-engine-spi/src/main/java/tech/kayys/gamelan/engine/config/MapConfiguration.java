package tech.kayys.gamelan.engine.config;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable, plain-Java {@link Configuration} backed by string values.
 *
 * <p>This implementation is suitable for embedded hosts and tests that do not
 * want to depend on MicroProfile Config or another configuration container.
 * Values are converted only when requested; unsupported target types fail
 * explicitly rather than relying on a runtime-specific converter registry.</p>
 */
public final class MapConfiguration implements Configuration {

    private final Map<String, String> values;
    private final String prefix;

    public MapConfiguration(Map<String, String> values) {
        this(values, "");
    }

    private MapConfiguration(Map<String, String> values, String prefix) {
        Objects.requireNonNull(values, "values");
        Map<String, String> copy = new LinkedHashMap<>();
        values.forEach((key, value) -> copy.put(
                requireKey(key), Objects.requireNonNull(value, "Configuration value for " + key)));
        this.values = Map.copyOf(copy);
        this.prefix = prefix;
    }

    @Override
    public Optional<String> get(String key) {
        return Optional.ofNullable(values.get(qualify(key)));
    }

    @Override
    public <T> Optional<T> get(String key, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return get(key).map(value -> convert(value, type, qualify(key)));
    }

    @Override
    public String require(String key) {
        return get(key).orElseThrow(
                () -> new IllegalStateException("Missing required configuration: " + qualify(key)));
    }

    @Override
    public Configuration scoped(String scope) {
        String normalized = normalizePrefix(scope);
        String scopedPrefix = normalized.isEmpty()
                ? prefix
                : prefix.isEmpty() ? normalized : prefix + "." + normalized;
        return new MapConfiguration(values, scopedPrefix);
    }

    private String qualify(String key) {
        String normalized = requireKey(key);
        return prefix.isEmpty() ? normalized : prefix + "." + normalized;
    }

    private static String requireKey(String key) {
        Objects.requireNonNull(key, "key");
        String normalized = key.trim();
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException("Configuration key must not be blank");
        }
        return normalized;
    }

    private static String normalizePrefix(String prefix) {
        if (prefix == null || prefix.isBlank()) {
            return "";
        }
        String normalized = prefix.trim().replaceAll("^\\.+|\\.+$", "");
        if (normalized.isBlank()) {
            return "";
        }
        for (String segment : normalized.split("\\.", -1)) {
            if (segment.isBlank()) {
                throw new IllegalArgumentException("Configuration scope contains an empty segment: " + prefix);
            }
        }
        return normalized;
    }

    private static <T> T convert(String value, Class<T> type, String key) {
        try {
            Object converted;
            if (type == String.class) {
                converted = value;
            } else if (type == Boolean.class || type == boolean.class) {
                if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                    throw new IllegalArgumentException("Expected true or false");
                }
                converted = Boolean.valueOf(value);
            } else if (type == Integer.class || type == int.class) {
                converted = Integer.valueOf(value);
            } else if (type == Long.class || type == long.class) {
                converted = Long.valueOf(value);
            } else if (type == Double.class || type == double.class) {
                converted = Double.valueOf(value);
            } else if (type == Float.class || type == float.class) {
                converted = Float.valueOf(value);
            } else if (type == Short.class || type == short.class) {
                converted = Short.valueOf(value);
            } else if (type == Byte.class || type == byte.class) {
                converted = Byte.valueOf(value);
            } else if (type == BigDecimal.class) {
                converted = new BigDecimal(value);
            } else if (type == BigInteger.class) {
                converted = new BigInteger(value);
            } else if (type == Duration.class) {
                converted = Duration.parse(value);
            } else if (type == URI.class) {
                converted = URI.create(value);
            } else if (type == UUID.class) {
                converted = UUID.fromString(value);
            } else if (type.isEnum()) {
                converted = Enum.valueOf(type.asSubclass(Enum.class), value);
            } else {
                throw new IllegalArgumentException("Unsupported configuration type: " + type.getName());
            }
            @SuppressWarnings("unchecked")
            T result = (T) converted;
            return result;
        } catch (RuntimeException exception) {
            if (exception instanceof IllegalArgumentException
                    && exception.getMessage() != null
                    && exception.getMessage().startsWith("Unsupported configuration type:")) {
                throw exception;
            }
            throw new IllegalArgumentException(
                    "Cannot convert configuration '" + key + "' to " + type.getName(), exception);
        }
    }
}
