package org.pangrova.streaming.api.checkpoint;

import org.pangrova.common.api.annotation.Internal;

import java.util.Map;

/**
 * Advisory committed running-stream definition feed for the active maintenance Coordinator.
 * A snapshot or wakeup is never an authorization, execution grant, or checkpoint acknowledgement.
 * Consumers must still use the original durable owner and revision revalidation before side effects.
 */
@Internal
public interface RunningStreamFeed extends AutoCloseable {
    /** Wakes the existing reconciler after a committed snapshot is installed. */
    void start(Runnable onChange);

    /** Updates the maintenance-leader subscription; inactive feeds expose an empty snapshot. */
    void setActive(boolean leader);

    /**
     * Returns the immutable current advisory snapshot. Preserve the same value instance for an
     * unchanged definition within one subscription; replacement or reconnection may invalidate it.
     */
    Map<String, StreamState> snapshot();

    @Override
    void close();
}
