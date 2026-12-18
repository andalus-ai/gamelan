package tech.kayys.gamelan.engine.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class MapConfigurationTest {

    @Test
    void readsAndConvertsScalarValues() {
        MapConfiguration configuration = new MapConfiguration(Map.of(
                "service.enabled", "true",
                "service.port", "8080",
                "service.timeout", "PT15S",
                "service.id", "8a2f6c5e-8c45-4e88-8a21-57e6e7e6f601"));

        assertEquals("true", configuration.get("service.enabled").orElseThrow());
        assertEquals(Boolean.TRUE, configuration.get("service.enabled", Boolean.class).orElseThrow());
        assertEquals(8080, configuration.get("service.port", Integer.class).orElseThrow());
        assertEquals(Duration.ofSeconds(15), configuration.get("service.timeout", Duration.class).orElseThrow());
        assertEquals(UUID.fromString("8a2f6c5e-8c45-4e88-8a21-57e6e7e6f601"),
                configuration.get("service.id", UUID.class).orElseThrow());
    }

    @Test
    void scopesConfigurationWithoutMutatingOriginal() {
        MapConfiguration configuration = new MapConfiguration(Map.of(
                "gamelan.plugins.enabled", "true",
                "gamelan.http.port", "8080"));

        Configuration plugins = configuration.scoped("gamelan").scoped("plugins");

        assertEquals("true", plugins.get("enabled").orElseThrow());
        assertFalse(plugins.get("http.port").isPresent());
        assertEquals("8080", configuration.get("gamelan.http.port").orElseThrow());
    }

    @Test
    void distinguishesMissingValuesFromInvalidValues() {
        MapConfiguration configuration = new MapConfiguration(Map.of("worker.count", "many"));

        assertFalse(configuration.get("missing").isPresent());
        assertThrows(IllegalStateException.class, () -> configuration.require("missing"));
        assertThrows(IllegalArgumentException.class,
                () -> configuration.get("worker.count", Integer.class));
        assertThrows(IllegalArgumentException.class,
                () -> configuration.get("worker.count", Object.class));
    }

    @Test
    void rejectsInvalidKeysAndNullValues() {
        assertThrows(IllegalArgumentException.class, () -> new MapConfiguration(Map.of(" ", "value")));
        assertThrows(IllegalArgumentException.class,
                () -> new MapConfiguration(Map.of("a..b", "value")).scoped("a..b"));
    }
}
