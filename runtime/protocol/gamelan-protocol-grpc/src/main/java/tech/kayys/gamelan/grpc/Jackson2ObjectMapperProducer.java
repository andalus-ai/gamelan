package tech.kayys.gamelan.grpc;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

/**
 * Supplies the Jackson 2 mapper required by {@link GrpcMapper}.
 *
 * <p>Quarkus 4 exposes Jackson 3 through its standard Jackson extension,
 * while this protocol adapter still uses Jackson 2 APIs. Keeping the bridge
 * in this module makes the CDI dependency travel with the mapper instead of
 * relying on an unrelated runtime-engine artifact to provide it.
 */
@Singleton
public class Jackson2ObjectMapperProducer {

    @Produces
    @Singleton
    public ObjectMapper objectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }
}
