package org.pangrova.common.client.stage;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Exact public Stage import progress; cancellation intent is not physical drain. */
public record StageImportStatus(
        @JsonProperty("importId") UUID importId,
        @JsonProperty("state") State state,
        @JsonProperty("requestedSources") int requestedSources,
        @JsonProperty("discoveredSources") int discoveredSources,
        @JsonProperty("manifestSha256") String manifestSha256,
        @JsonProperty("failureCode") String failureCode) {
    private static final int MAX_FAILURE_CODE_CHARS = 128;

    public enum State {
        DISCOVERING, PREPARING, WRITING, CANCEL_REQUESTED, PUBLISHED, ABORTED, FAILED
    }

    public StageImportStatus {
        Objects.requireNonNull(importId, "import ID");
        Objects.requireNonNull(state, "import state");
        requireCounts(requestedSources, discoveredSources);
        requireManifest(state, requestedSources, discoveredSources, manifestSha256);
        requireFailure(state, failureCode);
        if (StageDiscoveryFailureCode.matches(failureCode)
                && (state != State.FAILED || manifestSha256 != null || discoveredSources == requestedSources)) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireCounts(int requestedSources, int discoveredSources) {
        if (requestedSources < 1 || requestedSources > StageSourceSelection.MAX_SOURCES
                || discoveredSources < 0 || discoveredSources > requestedSources) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireManifest(State state, int requestedSources, int discoveredSources,
            String manifestSha256) {
        if (manifestSha256 != null && !Sha256Digests.isSha256Hex(manifestSha256)) {
            throw StageImportWire.invalid();
        }
        if (state == State.PUBLISHED && (discoveredSources != requestedSources || manifestSha256 == null)) {
            throw StageImportWire.invalid();
        }
    }

    private static void requireFailure(State state, String failureCode) {
        if (failureCode != null && (failureCode.isBlank() || failureCode.length() > MAX_FAILURE_CODE_CHARS
                || failureCode.codePoints().anyMatch(Character::isISOControl))) {
            throw StageImportWire.invalid();
        }
        if ((state == State.FAILED && failureCode == null)
                || (state != State.FAILED && state != State.ABORTED && failureCode != null)) {
            throw StageImportWire.invalid();
        }
    }

    /** Reject JSON coercion of revision counts/IDs and unrecognized job states. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static StageImportStatus fromWire(Map<String, Object> fields) {
        if (fields == null) throw StageImportWire.invalid();
        return new StageImportStatus(StageImportWire.uuid(fields.get("importId")),
                State.valueOf(StageImportWire.text(fields.get("state"))),
                StageImportWire.exactInt(fields.get("requestedSources")),
                StageImportWire.exactInt(fields.get("discoveredSources")),
                StageImportWire.optionalText(fields.get("manifestSha256")),
                StageImportWire.optionalText(fields.get("failureCode")));
    }

    @JsonIgnore
    public boolean terminal() {
        return state == State.PUBLISHED || state == State.ABORTED || state == State.FAILED;
    }
}
