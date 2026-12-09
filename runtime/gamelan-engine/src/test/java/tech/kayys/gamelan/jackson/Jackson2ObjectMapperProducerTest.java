package tech.kayys.gamelan.jackson;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

class Jackson2ObjectMapperProducerTest {

    record Stamped(String id, Instant at, Duration ttl) {
    }

    @Test
    void producedMapperRoundTripsJavaTimeTypes() throws Exception {
        ObjectMapper mapper = new Jackson2ObjectMapperProducer().objectMapper();
        Stamped in = new Stamped("lease-1", Instant.parse("2026-12-09T08:00:00.123456789Z"), Duration.ofMinutes(2));

        Stamped out = mapper.readValue(mapper.writeValueAsString(in), Stamped.class);

        assertEquals(in, out);
    }
}
