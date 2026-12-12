package tech.kayys.gamelan.runtime.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.saga.CompensationState;

/**
 * A run with a failed node starts compensation, and the file repository writes the run with its CompensationState.
 * The record's derived accessors (isComplete, isFailed, getNextNodeToCompensate, ...) were written as properties
 * too, so reading the stored run back failed with 'Unrecognized field "failed"' and the run could not be driven.
 */
class CompensationStateJsonTest {

    private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

    @Test
    void aCompensationStateIsStoredAsItsComponentsOnly() throws Exception {
        CompensationState state = CompensationState.create(List.of(NodeId.of("a"), NodeId.of("b")));

        JsonNode json = mapper.valueToTree(state);

        assertFalse(json.has("failed"));
        assertFalse(json.has("complete"));
        assertFalse(json.has("nextNodeToCompensate"));
        assertFalse(json.has("totalNodesToCompensate"));
        assertFalse(json.has("compensatedCount"));
        assertFalse(json.has("completionPercentage"));
        assertTrue(json.has("nodesToCompensate"));
    }

    @Test
    void aCompensationStateReadsBackFromItsJson() throws Exception {
        CompensationState state = CompensationState.create(List.of(NodeId.of("a"), NodeId.of("b")));

        CompensationState read = mapper.readValue(mapper.writeValueAsString(state), CompensationState.class);

        assertEquals(state.nodesToCompensate(), read.nodesToCompensate());
        assertEquals(state.status(), read.status());
        assertEquals(NodeId.of("a"), read.getNextNodeToCompensate());
    }
}
