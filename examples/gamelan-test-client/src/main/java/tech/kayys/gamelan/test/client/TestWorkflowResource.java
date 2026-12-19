package tech.kayys.gamelan.test.client;

import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import tech.kayys.gamelan.engine.node.NodeDefinition;
import tech.kayys.gamelan.engine.node.NodeId;
import tech.kayys.gamelan.engine.node.NodeType;
import tech.kayys.gamelan.engine.run.RunResponse;
import tech.kayys.gamelan.engine.run.Transition;
import tech.kayys.gamelan.sdk.client.GamelanClient;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Path("/test-workflow")
public class TestWorkflowResource {

        @Inject
        GamelanClient gamelanClient;

        @GET
        @Path("/trigger")
        @Produces(MediaType.TEXT_PLAIN)
        public Uni<String> triggerWorkflow() {
                String workflowId = "simulation-workflow-" + UUID.randomUUID();

                // 1. Define Step 1
                NodeId step1Id = new NodeId("step1");
                NodeDefinition step1 = new NodeDefinition(
                                step1Id,
                                "Process Data - Step 1",
                                NodeType.EXECUTOR,
                                "test-executor",
                                Map.of("action", "validate", "payload", "Initial data"),
                                List.of(), // No dependencies -> Start node
                                List.of(new Transition(new NodeId("step2"), null, Transition.TransitionType.SUCCESS)),
                                null,
                                java.time.Duration.ofSeconds(30),
                                true);

                // 2. Define Step 2
                NodeDefinition step2 = new NodeDefinition(
                                new NodeId("step2"),
                                "Finalize Data - Step 2",
                                NodeType.EXECUTOR,
                                "test-executor",
                                Map.of("action", "archive", "priority", "high"),
                                List.of(step1Id), // Depends on Step 1
                                List.of(), // End node
                                null,
                                java.time.Duration.ofSeconds(30),
                                false);

                // 3. Register and Start
                return gamelanClient.workflows().create(workflowId)
                                .version("1.0.0")
                                .addNode(step1)
                                .addNode(step2)
                                .execute()
                                .chain(def -> {
                                        System.out.println("Workflow definition created: " + def.id());
                                        return gamelanClient.runs().create(def.id().value())
                                                        .version(def.version())
                                                        .input("source", "Simulation Trigger")
                                                        .executeAndStart();
                                })
                                .map(run -> "Simulation started! Run ID: " + run.getRunId()
                                                + "\nCheck Gamelan Engine logs for execution details.");
        }

        /**
         * Creates one deterministic node for the separate-process gRPC worker E2E.
         * The executor type and node type intentionally match the dedicated
         * RemoteStreamE2EExecutor fixture in gamelan-test-executor.
         */
        @GET
        @Path("/remote-stream/trigger")
        @Produces(MediaType.TEXT_PLAIN)
        public Uni<String> triggerRemoteStreamWorkflow() {
                String workflowId = "remote-stream-e2e-" + UUID.randomUUID();
                NodeDefinition remoteTask = new NodeDefinition(
                                new NodeId("remote-stream-task"),
                                "Execute in remote gRPC worker",
                                NodeType.EXECUTOR,
                                "remote-stream-e2e",
                                Map.of("payload", "remote-stream-acceptance"),
                                List.of(),
                                List.of(),
                                null,
                                java.time.Duration.ofSeconds(30),
                                true);

                return gamelanClient.workflows().create(workflowId)
                                .version("1.0.0")
                                .addNode(remoteTask)
                                .execute()
                                .chain(def -> gamelanClient.runs().create(def.id().value())
                                                .version(def.version())
                                                .input("source", "Remote gRPC E2E")
                                                .executeAndStart())
                                .map(run -> run.getRunId());
        }

        /**
         * Returns the authoritative run state through the same remote client used
         * to create the test workflow, allowing the process-level harness to poll
         * for completion and inspect the deterministic executor output.
         */
        @GET
        @Path("/remote-stream/runs/{runId}")
        @Produces(MediaType.APPLICATION_JSON)
        public Uni<RunResponse> getRemoteStreamRun(@PathParam("runId") String runId) {
                return gamelanClient.runs().get(runId);
        }
}
