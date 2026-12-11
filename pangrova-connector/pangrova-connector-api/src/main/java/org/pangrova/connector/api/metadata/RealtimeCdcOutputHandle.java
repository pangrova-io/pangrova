package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/** The exact original event-table allocation, distinct from ordinary APPEND or business-row CDC MERGE. */
@Experimental
public interface RealtimeCdcOutputHandle extends ConnectorOutputTableHandle {
    String MODE = "CDC_EVENT_APPEND";

    @Override
    default String writeMode() {
        return MODE;
    }
}
