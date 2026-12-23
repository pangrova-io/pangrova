package org.pangrova.common.client.stage;

import org.pangrova.common.enums.StageImportState;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Exact public Stage import progress; cancellation intent is not physical drain. */
public record StageImportStatus(
        @JsonProperty("importId") UUID importId,
        @JsonProperty("state") StageImportState state,
        @JsonProperty("requestedSources") int requestedSources,
        @JsonProperty("discoveredSources") int discoveredSources,
        @JsonProperty("manifestSha256") String manifestSha256,
        @JsonProperty("failureCode") String failureCode,
        @JsonInclude(JsonInclude.Include.NON_NULL)
        @JsonProperty("requestSha256") String requestSha256) {
    private static final int MAX_FAILURE_CODE_CHARS = 128;


    public StageImportStatus(UUID importId, StageImportState state, int requestedSources, int discoveredSources,
            String manifestSha256, String failureCode) {
        this(importId, state, requestedSources, discoveredSources, manifestSha256, failureCode, null);
    }

    public StageImportStatus {
        Objects.requireNonNull(importId, "import ID");
        Objects.requireNonNull(state, "import state");
        requireCounts(requestedSources, discoveredSources);
        requireManifest(state, requestedSources, discoveredSources, manifestSha256);
        requireFailure(state, failureCode);
        if (requestSha256 != null && !Sha256Digests.isSha256Hex(requestSha256)) {
            throw StageImportWire.invalid();
        }
        if (StageDiscoveryFailureCode.matches(failureCode)
                && (state != StageImportState.FAILED || manifestSha256 != null
                    || discoveredSources == requestedSources)) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireCounts(int requestedSources, int discoveredSources) {
        if (requestedSources < 1 || requestedSources > StageSourceSelection.MAX_SOURCES
                || discoveredSources < 0 || discoveredSources > requestedSources) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireManifest(StageImportState state, int requestedSources, int discoveredSources,
            String manifestSha256) {
        if (manifestSha256 != null && !Sha256Digests.isSha256Hex(manifestSha256)) {
            throw StageImportWire.invalid();
        }
        if (state == StageImportState.PUBLISHED && (discoveredSources != requestedSources || manifestSha256 == null)) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireFailure(StageImportState state, String failureCode) {
        if (failureCode != null && (failureCode.isBlank() || failureCode.length() > MAX_FAILURE_CODE_CHARS
                || failureCode.codePoints().anyMatch(Character::isISOControl))) {
            throw StageImportWire.invalid();
        }
        if ((state == StageImportState.FAILED && failureCode == null)
                || (state != StageImportState.FAILED && state != StageImportState.ABORTED && failureCode != null)) {
            throw StageImportWire.invalid();
        }
    }

    /** Reject JSON coercion of revision counts/IDs and unrecognized job states. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportStatus fromWire(Map<String, Object> fields) {
        if (fields == null) throw StageImportWire.invalid();
        return new StageImportStatus(StageImportWire.uuid(fields.get("importId")),
                StageImportState.valueOf(StageImportWire.text(fields.get("state"))),
                StageImportWire.exactInt(fields.get("requestedSources")),
                StageImportWire.exactInt(fields.get("discoveredSources")),
                StageImportWire.optionalText(fields.get("manifestSha256")),
                StageImportWire.optionalText(fields.get("failureCode")),
                StageImportWire.optionalText(fields.get("requestSha256")));
    }

    @JsonIgnore
    public boolean terminal() {
        return state == StageImportState.PUBLISHED || state == StageImportState.ABORTED
                || state == StageImportState.FAILED;
    }
}
