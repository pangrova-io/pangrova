package org.pangrova.streaming.api.source;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;

/** A stateless Coordinator provider for partitioned, checkpointable change records.
 * Discovery and validation acquire no external resources. Each open transfers one distinct
 * reader to a pipeline, which owns its poll, seek, explicit offset commit and close lifecycle.
 * A partially failed open releases all acquired resources before throwing. */
@Experimental
public interface CdcSourceFactory {
    int API_VERSION = 3;

    /** Lowercase SQL identifier, unique among source factories on the Coordinator. */
    String identifier();

    int apiVersion();

    /** Rejects invalid settings before the stream definition is persisted. */
    void validate(Map<String, String> properties);

    /**
     * Verifies that the provider settings name the one logical source in the admitted task.
     * The registry first validates the settings. This check opens no reader and must not
     * acknowledge offsets; configuration field names and their semantics belong to the provider.
     */
    void validateTaskSource(String admittedSource, Map<String, String> properties);

    /** Source observation uses the standard bounded delivery window. */
    default CdcSourceReader open(String checkpointId, Map<String, String> properties) {
        return open(checkpointId, properties, CdcBufferBudget.standard());
    }

    /** Opens a reader with an explicit bounded task delivery window. */
    CdcSourceReader open(String checkpointId, Map<String, String> properties, CdcBufferBudget budget);
}
