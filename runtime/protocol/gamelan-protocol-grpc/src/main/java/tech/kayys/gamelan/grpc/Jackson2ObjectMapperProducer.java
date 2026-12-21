package tech.kayys.gamelan.grpc;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;

/**
 * Supplies the Jackson 2 mapper required by this protocol adapter's CDI
 * components while the Quarkus 4 application uses Jackson 3 for REST.
 *
 * <p>The gRPC adapter owns the legacy Jackson 2 dependency and its
 * {@code GrpcMapper}; consumers such as remote executor applications must not
 * need to depend on the full Gamelan engine merely to satisfy this injection.
 */
@Singleton
public class Jackson2ObjectMapperProducer {

    @Produces
    @Singleton
    public ObjectMapper objectMapper() {
        return new ObjectMapper().registerModule(new JavaTimeModule());
    }
}
