package tech.kayys.gamelan.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class Jackson2ObjectMapperProducerTest {

    @Test
    void producesMapperWithJavaTimeSupport() throws Exception {
        ObjectMapper mapper = new Jackson2ObjectMapperProducer().objectMapper();
        Instant value = Instant.parse("2026-12-21T02:00:00Z");

        String json = mapper.writeValueAsString(value);

        assertNotNull(json);
        assertEquals(value, mapper.readValue(json, Instant.class));
    }
}
