package tech.kayys.gamelan.runtime.repository;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.io.TempDir;

import tech.kayys.gamelan.engine.repository.WorkflowRunRepository;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunRepositoryContract;
import tech.kayys.gamelan.engine.repository.contract.WorkflowRunCursorQueryContract;
import tech.kayys.gamelan.engine.workflow.WorkflowDefinition;

class FileWorkflowRunRepositoryContractTest implements WorkflowRunRepositoryContract, WorkflowRunCursorQueryContract {

    @TempDir
    Path temporaryDirectory;

    @Override
    public WorkflowRunRepository newWorkflowRunRepository(WorkflowDefinition definition) {
        InMemoryWorkflowDefinitionRepository definitions = new InMemoryWorkflowDefinitionRepository();
        definitions.save(definition, definition.tenantId()).await().indefinitely();

        try {
            Path repositoryDirectory = Files.createTempDirectory(
                    temporaryDirectory, "workflow-run-repository-");
            return new FileWorkflowRunRepository(repositoryDirectory, definitions);
        } catch (IOException error) {
            throw new IllegalStateException("Unable to create file repository test directory", error);
        }
    }
}
