package tech.kayys.gamelan.core.executor;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

import tech.kayys.gamelan.engine.executor.ExecutorClientFactory;
import tech.kayys.gamelan.engine.executor.ExecutorDispatcher;

/**
 * CDI adapter that wires the portable RPC dispatcher into the hosted runtime.
 */
@ApplicationScoped
public class ExecutorDispatcherProducer {

    @Produces
    @ApplicationScoped
    ExecutorDispatcher executorDispatcher(ExecutorClientFactory clientFactory) {
        return new RpcExecutorDispatcher(clientFactory);
    }
}
