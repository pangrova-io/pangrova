package org.pangrova.operations.upgrade;

import java.time.Duration;

/**
 * SPI for node lifecycle operations during rolling upgrades.
 * Implementations handle the actual infrastructure interaction.
 */
public interface NodeOperations {

    void drain(NodeInfo node, Duration timeout);

    void waitTasks(NodeInfo node);

    void stop(NodeInfo node);

    void deploy(NodeInfo node, String targetVersion);

    void start(NodeInfo node);

    /** Wait for a healthy runtime and return the version observed on that node. */
    String verify(NodeInfo node);

    void undrain(NodeInfo node);

    /** Quiesce traffic and restore the prior runtime, leaving admission drained for verification. */
    void rollback(NodeInfo node);
}
