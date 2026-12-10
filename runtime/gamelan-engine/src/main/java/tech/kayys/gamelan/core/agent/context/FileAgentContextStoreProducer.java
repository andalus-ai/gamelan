package tech.kayys.gamelan.core.agent.context;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import org.eclipse.microprofile.config.inject.ConfigProperty;

import io.quarkus.arc.properties.IfBuildProperty;
import tech.kayys.gamelan.engine.agent.context.AgentContextStore;

/**
 * Quarkus configuration and lifecycle adapter for the portable file store.
 */
@ApplicationScoped
public class FileAgentContextStoreProducer {

    @Produces
    @ApplicationScoped
    @IfBuildProperty(name = "gamelan.agent.context.store", stringValue = "file", enableIfMissing = true)
    AgentContextStore fileAgentContextStore(
            @ConfigProperty(name = "gamelan.agent.context.local.root", defaultValue = ".gamelan/agent-context")
            String rootDirectory,
            @ConfigProperty(name = "gamelan.agent.context.max-document-bytes", defaultValue = "8388608")
            long maxDocumentBytes,
            @ConfigProperty(name = "gamelan.agent.context.max-metadata-bytes", defaultValue = "262144")
            long maxMetadataBytes,
            @ConfigProperty(name = "gamelan.agent.context.max-list-results", defaultValue = "1000")
            int maxListResults) {
        return new FileAgentContextStore(
                java.nio.file.Path.of(rootDirectory),
                maxDocumentBytes,
                maxMetadataBytes,
                maxListResults);
    }
}
