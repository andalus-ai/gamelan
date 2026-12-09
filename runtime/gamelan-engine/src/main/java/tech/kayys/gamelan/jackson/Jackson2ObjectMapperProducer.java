package tech.kayys.gamelan.jackson;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

/**
 * Bridges legacy Jackson 2 consumers while the Quarkus 4 runtime uses Jackson 3.
 *
 * Quarkus 4's Jackson extension exposes a Jackson 3 JsonMapper. Existing Gamelan
 * modules still compile against Jackson 2's com.fasterxml namespace, so they
 * need an explicitly qualified-by-type CDI bean until those consumers migrate.
 *
 * <p>
 * The mapper must handle {@code java.time} types: the file-backed repositories
 * in {@code gamelan-runtime-core} store workflow definitions, runs and leases that
 * carry {@code Instant} and {@code Duration} fields, and a bare {@code ObjectMapper}
 * rejects them at the first write.
 */
@Singleton
public class Jackson2ObjectMapperProducer {

    @Produces
    @Singleton
    public ObjectMapper objectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }
}
