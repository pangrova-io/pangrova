package org.pangrova.common.client.stage;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.file.StageSourceSelection;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Caller-owned immutable logical Stage import intent; no provider URLs or credentials. */
public record StageImportRequest(
        @JsonProperty("importId") UUID importId,
        @JsonProperty("stageId") UUID stageId,
        @JsonProperty("destinationTableId") UUID destinationTableId,
        @JsonProperty("selection") StageSourceSelection selection) {
    private static final Set<String> FIELDS = Set.of("importId", "stageId", "destinationTableId", "selection");

    public StageImportRequest {
        Objects.requireNonNull(importId, "import ID");
        Objects.requireNonNull(stageId, "stage ID");
        Objects.requireNonNull(destinationTableId, "destination table ID");
        Objects.requireNonNull(selection, "Stage source selection");
    }

    /** Reads the sole canonical request shape with exact UUIDs and a typed source selection. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportRequest fromWire(Map<String, Object> fields) {
        if (fields == null || !fields.keySet().equals(FIELDS)) {
            throw new IllegalArgumentException("Invalid Stage import request");
        }
        return new StageImportRequest(StageImportWire.uuid(fields.get("importId")),
                StageImportWire.uuid(fields.get("stageId")),
                StageImportWire.uuid(fields.get("destinationTableId")),
                StageSourceSelection.fromWire(StageImportWire.object(fields.get("selection"))));
    }
}
