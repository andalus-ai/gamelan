package tech.kayys.gamelan.engine.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.run.RetryPolicy;
import tech.kayys.gamelan.engine.saga.CompensationPolicy;
import tech.kayys.gamelan.engine.saga.CompensationStrategy;
import tech.kayys.gamelan.engine.tenant.TenantId;

class WorkflowDefinitionMapperTest {

    private static WorkflowDefinition definition(CompensationPolicy compensation) {
        NodeDefinition only = new NodeDefinition(NodeId.of("only"), "only", NodeType.TASK, "local", Map.of(), List.of(), List.of(),
                RetryPolicy.none(), Duration.ZERO, true);
        return new WorkflowDefinition(WorkflowDefinitionId.of("wf"), TenantId.of("t"), "wf", "1.0.0", null, WorkflowMode.FLOW, List.of(only),
                Map.of(), Map.of(), null, RetryPolicy.none(), compensation);
    }

    @Test
    void aDisabledCompensationPolicyIsNotSentAsOneBecauseARequestsPolicyMeansEnabled() {
        assertNull(WorkflowDefinitionMapper.toCreateRequest(definition(CompensationPolicy.disabled())).compensationPolicy());
        assertNull(WorkflowDefinitionMapper.toCreateRequest(definition(null)).compensationPolicy(),
                "no policy at all is a disabled one: the definition turns null into disabled()");
    }

    @Test
    void anEnabledCompensationPolicyKeepsItsStrategyAndLimits() {
        var dto = WorkflowDefinitionMapper.toCreateRequest(definition(
                CompensationPolicy.enabled(CompensationStrategy.SEQUENTIAL, Duration.ofSeconds(90), true, 2))).compensationPolicy();
        assertNotNull(dto);
        assertEquals("SEQUENTIAL", dto.strategy());
        assertEquals(90, dto.timeoutSeconds());
        assertEquals(true, dto.failOnCompensationError());
    }
}
