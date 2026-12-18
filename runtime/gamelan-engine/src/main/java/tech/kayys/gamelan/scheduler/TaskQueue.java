package tech.kayys.gamelan.scheduler;

import tech.kayys.gamelan.engine.queue.TaskQueuePort;

/**
 * @deprecated Queue contracts belong to the portable engine SPI. This runtime-package
 * alias remains for source compatibility; new integrations should depend on TaskQueuePort.
 */
@Deprecated(forRemoval = false)
public interface TaskQueue extends TaskQueuePort {
}
