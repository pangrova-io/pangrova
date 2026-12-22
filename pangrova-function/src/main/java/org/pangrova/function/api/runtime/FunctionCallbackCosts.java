package org.pangrova.function.api.runtime;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Measurements owned by a single joined function callback. Provider threads
 * retain only this accumulator, never the argument arrays or JNI references.
 * Concurrent physical attempts contribute their individual elapsed intervals.
 */
@Experimental(reason = "G-SPI-08: function/UDF plugin SPI")
public final class FunctionCallbackCosts {
    private boolean governed;
    private long transportNanos;

    /** Indicates admission to a governed provider, including a cache hit without a send. */
    public synchronized void markGoverned() {
        governed = true;
    }

    /** Records the interval from acquisition of a physical attempt through close. */
    public synchronized void recordTransport(long nanos) {
        if (nanos < 0) {
            throw new IllegalArgumentException("Negative provider interval");
        }
        transportNanos = Math.addExact(transportNanos, nanos);
    }

    /** Returns whether a governed provider admitted work during this call. */
    public synchronized boolean governed() {
        return governed;
    }

    /** Sum of completed transport intervals, which can overlap across threads. */
    public synchronized long transportNanos() {
        return transportNanos;
    }
}
