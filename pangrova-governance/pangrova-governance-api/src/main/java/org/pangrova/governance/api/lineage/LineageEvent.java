package org.pangrova.governance.api.lineage;

import org.pangrova.governance.api.enums.LineageEventType;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Represents an OpenLineage-compatible run event.
 */
public record LineageEvent(
    LineageEventType eventType,
    String runId,
    String jobName,
    String sql,
    List<DatasetRef> inputDatasets,
    List<DatasetRef> outputDatasets,
    Map<String, String> facets,
    Instant timestamp
) {
    /** Stable identifier of a frozen logical fact, shared across physical delivery attempts. */
    public static final String DELIVERY_EVENT_ID = "deliveryEventId";

    public LineageEvent {
        inputDatasets = inputDatasets == null ? List.of() : List.copyOf(inputDatasets);
        outputDatasets = outputDatasets == null ? List.of() : List.copyOf(outputDatasets);
        facets = facets == null ? Map.of() : Map.copyOf(facets);
    }

}
